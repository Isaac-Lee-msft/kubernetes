/*
Copyright 2026 The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package cacher

import (
	"context"
	"fmt"
	"net/http"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/apiserver/pkg/apis/example"
	"k8s.io/apiserver/pkg/features"
	"k8s.io/apiserver/pkg/storage/cacher/metrics"
	cachertesting "k8s.io/apiserver/pkg/storage/cacher/testing"
	utilfeature "k8s.io/apiserver/pkg/util/feature"
	featuregatetesting "k8s.io/component-base/featuregate/testing"
	compbasemetrics "k8s.io/component-base/metrics"
	"k8s.io/component-base/metrics/testutil"
	"k8s.io/utils/clock"
	testingclock "k8s.io/utils/clock/testing"
)

// Tests of the WatchCacheStallResume backport to 1.37.

// terminatedPodWatchers returns apiserver_terminated_watchers_total of pods.
// The counter counts only once it is registered, so register it with a
// registry of the test first.
func terminatedPodWatchers(t *testing.T) float64 {
	t.Helper()
	compbasemetrics.NewKubeRegistry().MustRegister(metrics.TerminatedWatchersCounter)
	value, err := testutil.GetCounterMetricValue(metrics.TerminatedWatchersCounter.WithLabelValues("", "pods"))
	require.NoError(t, err)
	return value
}

// readPodRVs reads w until it delivers the pod with resourceVersion upTo and
// returns the resourceVersions of the pods it delivered.
func readPodRVs(t *testing.T, w watch.Interface, upTo uint64) []uint64 {
	t.Helper()
	var rvs []uint64
	timeout := time.After(wait.ForeverTestTimeout)
	for {
		select {
		case event, ok := <-w.ResultChan():
			if !ok {
				t.Fatalf("watch closed after %d events, before resourceVersion %d", len(rvs), upTo)
			}
			if event.Type == watch.Bookmark {
				continue
			}
			require.Equal(t, watch.Added, event.Type, "event %#v", event)
			rv := podResourceVersion(t, event.Object)
			rvs = append(rvs, rv)
			if rv == upTo {
				return rvs
			}
		case <-timeout:
			t.Fatalf("timed out after %d events, waiting for resourceVersion %d", len(rvs), upTo)
		}
	}
}

func podResourceVersion(t *testing.T, object runtime.Object) uint64 {
	t.Helper()
	if cacheable, ok := object.(runtime.CacheableObject); ok {
		object = cacheable.GetObject()
	}
	pod, ok := object.(*example.Pod)
	require.True(t, ok, "not a pod: %#v", object)
	rv, err := strconv.ParseUint(pod.ResourceVersion, 10, 64)
	require.NoError(t, err)
	return rv
}

func rvRange(from, to uint64) []uint64 {
	var rvs []uint64
	for rv := from; rv <= to; rv++ {
		rvs = append(rvs, rv)
	}
	return rvs
}

func (c *resyncMetricsTest) waitForStalledWatchers(want int) {
	c.t.Helper()
	if err := wait.PollUntilContextTimeout(context.Background(), time.Millisecond, wait.ForeverTestTimeout, true, func(context.Context) (bool, error) {
		c.RLock()
		defer c.RUnlock()
		return len(c.unsyncedWatchers) == want, nil
	}); err != nil {
		c.t.Fatalf("waiting for %d stalled watchers: %v", want, err)
	}
}

// A watcher that does not read is parked instead of closed, a healthy watcher
// gets every event, and the parked watcher gets every event, in order and
// once, when it reads again.
func TestStallResumeDeliversAllEventsInOrder(t *testing.T) {
	featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, features.WatchCacheStallResume, true)
	c := newResyncMetricsTest(t, newResyncMetricsRegistry(t), clock.RealClock{})
	terminatedBefore := terminatedPodWatchers(t)

	fast := c.open()
	defer fast.Stop()
	slow := c.open()
	defer slow.Stop()

	const events = 2000
	first, last := c.rv+1, c.rv+events
	fastRVs := make(chan []uint64, 1)
	go func() {
		fastRVs <- readPodRVs(t, fast, last)
	}()
	c.add(events)
	require.Equal(t, rvRange(first, last), <-fastRVs)

	// The slow watcher fell behind and is parked, not closed.
	c.RLock()
	_, stalled := c.unsyncedWatchers[slow.(*cacheWatcher).id]
	c.RUnlock()
	require.True(t, stalled, "the slow watcher is not stalled")
	require.Equal(t, terminatedBefore, terminatedPodWatchers(t))

	require.Equal(t, rvRange(first, last), readPodRVs(t, slow, last))
	c.waitForStalledWatchers(0)
	require.Equal(t, terminatedBefore, terminatedPodWatchers(t))

	// Both watchers are back with the dispatcher.
	c.add(1)
	require.Equal(t, []uint64{c.rv}, readPodRVs(t, slow, c.rv))
	require.Equal(t, []uint64{c.rv}, readPodRVs(t, fast, c.rv))
}

// A resync pass sends at most MaxResyncEvents events; a watcher that is
// further behind catches up over several passes.
func TestStallResumeCatchesUpOverSeveralPasses(t *testing.T) {
	featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, features.WatchCacheStallResume, true)
	c := newResyncMetricsTest(t, newResyncMetricsRegistry(t), clock.RealClock{})
	c.maxResyncEvents = 7

	w := c.open()
	defer w.Stop()
	first := c.rv + 1
	c.add(500)
	c.waitForStalledWatchers(1)
	require.Equal(t, rvRange(first, c.rv), readPodRVs(t, w, c.rv))
	c.waitForStalledWatchers(0)
}

// A parked watcher whose missed events are no longer in the history gets its
// buffered events, then a 410 error, and is closed.
func TestStallResumeTerminatesWatcherBehindHistory(t *testing.T) {
	featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, features.WatchCacheStallResume, true)
	c := newResyncMetricsTest(t, newResyncMetricsRegistry(t), clock.RealClock{})
	terminatedBefore := terminatedPodWatchers(t)

	w := c.open()
	defer w.Stop()
	first := c.rv + 1
	c.add(100)
	c.waitForStalledWatchers(1)

	c.watchCache.Lock()
	capacity := c.watchCache.history.capacity
	c.watchCache.history.upperBoundCapacity = capacity
	c.watchCache.Unlock()
	c.add(2 * capacity)

	expected := first
	timeout := time.After(wait.ForeverTestTimeout)
	for {
		var event watch.Event
		var ok bool
		select {
		case event, ok = <-w.ResultChan():
		case <-timeout:
			t.Fatal("timed out waiting for the watch error")
		}
		require.True(t, ok, "the watch closed without an error event")
		if event.Type == watch.Error {
			status, isStatus := event.Object.(*metav1.Status)
			require.True(t, isStatus, "not a status: %#v", event.Object)
			require.Equal(t, int32(http.StatusGone), status.Code)
			require.Equal(t, metav1.StatusReasonExpired, status.Reason)
			break
		}
		require.Equal(t, watch.Added, event.Type)
		require.Equal(t, expected, podResourceVersion(t, event.Object))
		expected++
	}
	select {
	case _, ok := <-w.ResultChan():
		require.False(t, ok, "the watch did not close after the error")
	case <-time.After(wait.ForeverTestTimeout):
		t.Fatal("timed out waiting for the watch to close")
	}
	require.Equal(t, terminatedBefore+1, terminatedPodWatchers(t))
	c.waitForStalledWatchers(0)
}

// With the gate on the dispatcher sends a watcher no event that it already got
// from the watch cache and no bookmark behind the events it was sent. With the
// gate off it filters nothing, as in 1.37.
func TestStallResumeDispatchSkipsByResourceVersion(t *testing.T) {
	for _, stallResume := range []bool{false, true} {
		t.Run(fmt.Sprintf("WatchCacheStallResume=%v", stallResume), func(t *testing.T) {
			featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, features.WatchCacheStallResume, stallResume)
			// The clock does not tick, so the test is the only dispatcher.
			fakeClock := testingclock.NewFakeClock(time.Now())
			cacher, _, err := newTestCacherWithoutSyncing(&cachertesting.MockStorage{}, fakeClock)
			require.NoError(t, err)
			defer cacher.Stop()
			require.NoError(t, cacher.Wait(context.Background()))

			allowAll := func(string, labels.Set, fields.Set, runtime.Object) bool { return true }
			w := newCacheWatcher(10, allowAll, emptyFunc, cacher.versioner, time.Time{}, true, cacher.groupResource, metrics.NewNoopWatcherMetricsObservers(), fakeClock, "", watchSelector{})
			cacher.Lock()
			w.id = cacher.watcherIdx
			cacher.watcherIdx++
			w.dispatchedResourceVersion = 200
			w.syncedResourceVersion = 200
			cacher.watchers.addWatcher(w)
			cacher.Unlock()

			for _, rv := range []uint64{150, 200, 201} {
				cacher.dispatchEvent(&watchCacheEvent{
					Type:            watch.Added,
					Object:          &example.Pod{ObjectMeta: metav1.ObjectMeta{Name: "pod", Namespace: "ns", ResourceVersion: strconv.FormatUint(rv, 10)}},
					ObjFields:       fields.Set{"metadata.namespace": "ns", "metadata.name": "pod"},
					Key:             "/pods/ns/pod",
					ResourceVersion: rv,
				})
			}
			for _, rv := range []uint64{199, 202} {
				// Make the bookmark of w due now.
				cacher.Lock()
				w.setBookmarkAfterResourceVersion(1)
				cacher.bookmarkWatchers = newTimeBucketWatchers(fakeClock, defaultBookmarkFrequency)
				cacher.bookmarkWatchers.addWatcherThreadUnsafe(w)
				cacher.Unlock()
				object := &example.Pod{}
				require.NoError(t, cacher.versioner.UpdateObject(object, rv))
				cacher.dispatchEvent(&watchCacheEvent{Type: watch.Bookmark, Object: object, ResourceVersion: rv})
			}

			var got []string
			for len(w.input) > 0 {
				item := <-w.input
				got = append(got, fmt.Sprintf("%s/%d", item.event.Type, item.event.ResourceVersion))
			}
			if stallResume {
				require.Equal(t, []string{"ADDED/201", "BOOKMARK/202"}, got)
			} else {
				require.Equal(t, []string{"ADDED/150", "ADDED/200", "ADDED/201", "BOOKMARK/199", "BOOKMARK/202"}, got)
			}
		})
	}
}

// A cacher that is stopped right after it is created must not race with its
// resync goroutine (upstream TestCacherStopImmediately, kubernetes/kubernetes#144013).
func TestStallResumeCacherStopImmediately(t *testing.T) {
	for _, stallResume := range []bool{true, false} {
		t.Run(fmt.Sprintf("WatchCacheStallResume=%v", stallResume), func(t *testing.T) {
			featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, features.WatchCacheStallResume, stallResume)
			backingStorage := &cachertesting.MockStorage{}
			for range 100 {
				cacher, _, err := newTestCacherWithoutSyncing(backingStorage, clock.RealClock{})
				require.NoError(t, err)
				cacher.Stop()
			}
		})
	}
}
