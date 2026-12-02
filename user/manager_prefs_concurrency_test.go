package user

import (
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/crypto/bcrypt"

	"heckel.io/ntfy/v2/util"
)

// errSubscriptionExistsTest is a stand-in for the server layer's conflict error
// in the manager-level primitive test.
var errSubscriptionExistsTest = errors.New("subscription already exists (test)")

// TestManager_UpdatePrefs_ConcurrentDistinctSubscriptions stresses the
// serialized read-modify-write chain directly: many goroutines add distinct
// subscriptions through UpdatePrefs and every one must be present afterwards.
func TestManager_UpdatePrefs_ConcurrentDistinctSubscriptions(t *testing.T) {
	forEachBackend(t, func(t *testing.T, newManager newManagerFunc) {
		conf := &Config{
			DefaultAccess:       PermissionReadWrite,
			BcryptCost:          bcrypt.MinCost,
			QueueWriterInterval: time.Hour,
		}
		a := newTestManagerFromConfig(t, newManager, conf)
		require.NoError(t, a.AddUser("phil", "phil", RoleUser, false))
		u, err := a.User("phil")
		require.NoError(t, err)

		const n = 32
		start := make(chan struct{})
		var wg sync.WaitGroup
		errs := make(chan error, n)
		for i := 0; i < n; i++ {
			wg.Add(1)
			topic := fmt.Sprintf("topic-%02d", i)
			go func(topic string) {
				defer wg.Done()
				<-start
				_, err := a.UpdatePrefs(u.ID, func(prefs *Prefs) error {
					prefs.Subscriptions = append(prefs.Subscriptions, &Subscription{
						BaseURL: "http://manager.example",
						Topic:   topic,
					})
					return nil
				})
				errs <- err
			}(topic)
		}
		close(start)
		wg.Wait()
		close(errs)
		for err := range errs {
			require.NoError(t, err)
		}

		u2, err := a.User("phil")
		require.NoError(t, err)
		require.Len(t, u2.Prefs.Subscriptions, n)
		seen := make(map[string]bool, n)
		for _, sub := range u2.Prefs.Subscriptions {
			require.Equal(t, "http://manager.example", sub.BaseURL)
			require.False(t, seen[sub.Topic])
			seen[sub.Topic] = true
		}
	})
}

// TestManager_UpdatePrefs_SameTopicConflict is the primitive-level counterpart
// of the HTTP same-topic conflict test: a mutator can abort the chain with a
// domain error and the previous state stays intact.
func TestManager_UpdatePrefs_SameTopicConflict(t *testing.T) {
	forEachBackend(t, func(t *testing.T, newManager newManagerFunc) {
		conf := &Config{
			DefaultAccess:       PermissionReadWrite,
			BcryptCost:          bcrypt.MinCost,
			QueueWriterInterval: time.Hour,
		}
		a := newTestManagerFromConfig(t, newManager, conf)
		require.NoError(t, a.AddUser("phil", "phil", RoleUser, false))
		u, err := a.User("phil")
		require.NoError(t, err)

		add := func(topic string) error {
			_, err := a.UpdatePrefs(u.ID, func(prefs *Prefs) error {
				for _, sub := range prefs.Subscriptions {
					if sub.BaseURL == "http://x" && sub.Topic == topic {
						return errSubscriptionExistsTest
					}
				}
				prefs.Subscriptions = append(prefs.Subscriptions, &Subscription{BaseURL: "http://x", Topic: topic})
				return nil
			})
			return err
		}

		require.NoError(t, add("dup"))
		err = add("dup")
		require.ErrorIs(t, err, errSubscriptionExistsTest)

		u2, err := a.User("phil")
		require.NoError(t, err)
		require.Len(t, u2.Prefs.Subscriptions, 1)
		require.Equal(t, "dup", u2.Prefs.Subscriptions[0].Topic)
	})
}

// TestManager_UpdatePrefs_PersistenceFailureKeepsPreviousState closes the
// underlying database pool to simulate a real persistence failure mid-chain,
// then reopens a fresh manager on the same data (like a process restart) and
// verifies the last committed preferences are intact and the failed mutation
// never reached disk.
func TestManager_UpdatePrefs_PersistenceFailureKeepsPreviousState(t *testing.T) {
	forEachBackend(t, func(t *testing.T, newManager newManagerFunc) {
		conf := &Config{
			DefaultAccess:       PermissionReadWrite,
			BcryptCost:          bcrypt.MinCost,
			QueueWriterInterval: time.Hour,
		}
		a := newTestManagerFromConfig(t, newManager, conf)
		require.NoError(t, a.AddUser("phil", "phil", RoleUser, false))
		u, err := a.User("phil")
		require.NoError(t, err)

		// Committed known-good state.
		_, err = a.UpdatePrefs(u.ID, func(prefs *Prefs) error {
			prefs.Language = util.String("de")
			prefs.Subscriptions = append(prefs.Subscriptions, &Subscription{
				BaseURL: "http://x", Topic: "kept",
			})
			return nil
		})
		require.NoError(t, err)

		// Persistence outage: close the pool underneath the manager.
		require.NoError(t, testDB(a).Close())

		_, err = a.UpdatePrefs(u.ID, func(prefs *Prefs) error {
			prefs.Subscriptions = append(prefs.Subscriptions, &Subscription{
				BaseURL: "http://x", Topic: "lost",
			})
			return nil
		})
		require.Error(t, err)

		// Reopen against the same database file/schema and read the durable state.
		a2 := newManager(conf)
		t.Cleanup(func() { _ = a2.Close() })
		u2, err := a2.User("phil")
		require.NoError(t, err)
		require.Equal(t, "de", *u2.Prefs.Language)
		require.Len(t, u2.Prefs.Subscriptions, 1)
		require.Equal(t, "kept", u2.Prefs.Subscriptions[0].Topic)
	})
}

// TestManager_UpdatePrefs_HookAbortDoesNotWrite verifies that a hook error at
// the pre-write phase rolls the transaction back and a subsequent update on the
// same manager sees and extends the previous state.
func TestManager_UpdatePrefs_HookAbortDoesNotWrite(t *testing.T) {
	forEachBackend(t, func(t *testing.T, newManager newManagerFunc) {
		conf := &Config{
			DefaultAccess:       PermissionReadWrite,
			BcryptCost:          bcrypt.MinCost,
			QueueWriterInterval: time.Hour,
		}
		a := newTestManagerFromConfig(t, newManager, conf)
		require.NoError(t, a.AddUser("phil", "phil", RoleUser, false))
		u, err := a.User("phil")
		require.NoError(t, err)

		abort := errors.New("hook abort")
		restore := a.SetPrefsUpdateHookForTest(func(phase PrefsUpdatePhase, _ string) error {
			if phase == PrefsUpdatePhaseBeforeWrite {
				return abort
			}
			return nil
		})
		_, err = a.UpdatePrefs(u.ID, func(prefs *Prefs) error {
			prefs.Subscriptions = append(prefs.Subscriptions, &Subscription{BaseURL: "http://x", Topic: "aborted"})
			return nil
		})
		require.ErrorIs(t, err, abort)
		restore()

		_, err = a.UpdatePrefs(u.ID, func(prefs *Prefs) error {
			prefs.Subscriptions = append(prefs.Subscriptions, &Subscription{BaseURL: "http://x", Topic: "committed"})
			return nil
		})
		require.NoError(t, err)

		u2, err := a.User("phil")
		require.NoError(t, err)
		require.Len(t, u2.Prefs.Subscriptions, 1)
		require.Equal(t, "committed", u2.Prefs.Subscriptions[0].Topic)
	})
}
