// The gen-gang-width family's rows of the table, written from the walks' facts.

package replay_test

// Every wide-gang walk of the family is read for the gang's unity: a
// push, a push set back, a scale and a member lost at rest, at eight and
// sixteen pods a gang. A lost member is walked twice: gone before a pass
// lists it, and listed for two passes while it stops. Those walks are
// also rows of the short-gang table.
var wideGangUnityWalksGenGangWidth = []string{
	"two-gangs-of-eight-surge-push-one-gang-at-a-time",
	"three-gangs-of-eight-surge-push-one-gang-at-a-time",
	"two-gangs-of-eight-recreate-push-one-gang-at-a-time",
	"three-gangs-of-eight-recreate-push-one-gang-at-a-time",
	"two-gangs-of-eight-in-place-push-one-gang-at-a-time",
	"three-gangs-of-eight-in-place-push-one-gang-at-a-time",
	"two-gangs-of-eight-leader-deleted-at-rest-policy-none",
	"two-gangs-of-eight-leader-deleted-at-rest-policy-recreate",
	"two-gangs-of-eight-worker-deleted-at-rest-policy-none",
	"two-gangs-of-eight-worker-deleted-at-rest-policy-recreate",
	"three-gangs-of-eight-scaled-down-to-two-under-surge",
	"three-gangs-of-eight-scaled-down-to-two-under-recreate",
	"two-gangs-of-eight-scaled-up-to-three-under-surge",
	"two-gangs-of-eight-scaled-up-to-three-under-recreate",
	"two-gangs-of-eight-surge-push-set-back-at-the-first-new-pod",
	"two-gangs-of-eight-recreate-push-set-back-at-the-first-new-pod",
	"one-gang-of-eight-recreate-push-one-gang-at-a-time",
	"one-gang-of-eight-in-place-push-one-gang-at-a-time",
	"one-gang-of-eight-leader-deleted-at-rest-policy-none",
	"one-gang-of-eight-leader-deleted-at-rest-policy-recreate",
	"one-gang-of-eight-worker-deleted-at-rest-policy-none",
	"one-gang-of-eight-worker-deleted-at-rest-policy-recreate",
	"one-gang-of-eight-recreate-push-set-back-at-the-first-new-pod",
	"two-gangs-of-sixteen-surge-push-one-gang-at-a-time",
	"three-gangs-of-sixteen-surge-push-one-gang-at-a-time",
	"two-gangs-of-sixteen-recreate-push-one-gang-at-a-time",
	"three-gangs-of-sixteen-recreate-push-one-gang-at-a-time",
	"two-gangs-of-sixteen-in-place-push-one-gang-at-a-time",
	"three-gangs-of-sixteen-in-place-push-one-gang-at-a-time",
	"two-gangs-of-sixteen-leader-deleted-at-rest-policy-none",
	"two-gangs-of-sixteen-leader-deleted-at-rest-policy-recreate",
	"two-gangs-of-sixteen-worker-deleted-at-rest-policy-none",
	"two-gangs-of-sixteen-worker-deleted-at-rest-policy-recreate",
	"three-gangs-of-sixteen-scaled-down-to-two-under-surge",
	"three-gangs-of-sixteen-scaled-down-to-two-under-recreate",
	"two-gangs-of-sixteen-scaled-up-to-three-under-surge",
	"two-gangs-of-sixteen-scaled-up-to-three-under-recreate",
	"two-gangs-of-sixteen-surge-push-set-back-at-the-first-new-pod",
	"two-gangs-of-sixteen-recreate-push-set-back-at-the-first-new-pod",
	"one-gang-of-sixteen-recreate-push-one-gang-at-a-time",
	"one-gang-of-sixteen-in-place-push-one-gang-at-a-time",
	"one-gang-of-sixteen-leader-deleted-at-rest-policy-none",
	"one-gang-of-sixteen-leader-deleted-at-rest-policy-recreate",
	"one-gang-of-sixteen-worker-deleted-at-rest-policy-none",
	"one-gang-of-sixteen-worker-deleted-at-rest-policy-recreate",
	"one-gang-of-sixteen-recreate-push-set-back-at-the-first-new-pod",
	"two-gangs-of-eight-leader-deleted-at-rest-seen-stopped-policy-none",
	"two-gangs-of-eight-leader-deleted-at-rest-seen-stopped-policy-recreate",
	"two-gangs-of-eight-worker-deleted-at-rest-seen-stopped-policy-none",
	"two-gangs-of-eight-worker-deleted-at-rest-seen-stopped-policy-recreate",
	"one-gang-of-eight-leader-deleted-at-rest-seen-stopped-policy-none",
	"one-gang-of-eight-leader-deleted-at-rest-seen-stopped-policy-recreate",
	"one-gang-of-eight-worker-deleted-at-rest-seen-stopped-policy-none",
	"one-gang-of-eight-worker-deleted-at-rest-seen-stopped-policy-recreate",
	"two-gangs-of-sixteen-leader-deleted-at-rest-seen-stopped-policy-none",
	"two-gangs-of-sixteen-leader-deleted-at-rest-seen-stopped-policy-recreate",
	"two-gangs-of-sixteen-worker-deleted-at-rest-seen-stopped-policy-none",
	"two-gangs-of-sixteen-worker-deleted-at-rest-seen-stopped-policy-recreate",
	"one-gang-of-sixteen-leader-deleted-at-rest-seen-stopped-policy-none",
	"one-gang-of-sixteen-leader-deleted-at-rest-seen-stopped-policy-recreate",
	"one-gang-of-sixteen-worker-deleted-at-rest-seen-stopped-policy-none",
	"one-gang-of-sixteen-worker-deleted-at-rest-seen-stopped-policy-recreate",
}

// A push with the first new pod of one runner deleted by hand on gang 0:
// no gang ever holds pods of two versions.
var wideGangUnityWalksGenGangWidthRotatingLosses = []string{
	"gen-gang-width-three-gangs-of-eight-recreate-leader-lost-at-first-new-pod-policy-none",
	"gen-gang-width-three-gangs-of-eight-recreate-leader-lost-at-first-new-pod-policy-recreate",
	"gen-gang-width-three-gangs-of-eight-recreate-leader-lost-at-first-new-pod-seen-stopped-policy-none",
	"gen-gang-width-three-gangs-of-eight-recreate-leader-lost-at-first-new-pod-seen-stopped-policy-recreate",
	"gen-gang-width-three-gangs-of-eight-recreate-worker-lost-at-first-new-pod-policy-none",
	"gen-gang-width-three-gangs-of-eight-recreate-worker-lost-at-first-new-pod-policy-recreate",
	"gen-gang-width-three-gangs-of-eight-recreate-worker-lost-at-first-new-pod-seen-stopped-policy-none",
	"gen-gang-width-three-gangs-of-eight-recreate-worker-lost-at-first-new-pod-seen-stopped-policy-recreate",
	"gen-gang-width-three-gangs-of-sixteen-recreate-leader-lost-at-first-new-pod-policy-none",
	"gen-gang-width-three-gangs-of-sixteen-recreate-leader-lost-at-first-new-pod-policy-recreate",
	"gen-gang-width-three-gangs-of-sixteen-recreate-leader-lost-at-first-new-pod-seen-stopped-policy-none",
	"gen-gang-width-three-gangs-of-sixteen-recreate-leader-lost-at-first-new-pod-seen-stopped-policy-recreate",
	"gen-gang-width-three-gangs-of-sixteen-recreate-worker-lost-at-first-new-pod-policy-none",
	"gen-gang-width-three-gangs-of-sixteen-recreate-worker-lost-at-first-new-pod-policy-recreate",
	"gen-gang-width-three-gangs-of-sixteen-recreate-worker-lost-at-first-new-pod-seen-stopped-policy-none",
	"gen-gang-width-three-gangs-of-sixteen-recreate-worker-lost-at-first-new-pod-seen-stopped-policy-recreate",
	"gen-gang-width-two-gangs-of-eight-recreate-two-step-timed-canary-completes",
}

func init() {
	wideGangUnityWalks = append(wideGangUnityWalks, wideGangUnityWalksGenGangWidth...)
	wideGangUnityWalks = append(wideGangUnityWalks, wideGangUnityWalksGenGangWidthRotatingLosses...)
}
