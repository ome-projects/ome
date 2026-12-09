package isvcreplay_test

// The gen-switch family's rows of uncountedFailureWalks. Each walk of a
// strategy switch at the held moment stages the two rows of the failed gang
// surge Failed before any retry record counts them, and names the Instance
// walk of the same order of the switch and the fix. Each walk of a missing
// key before a policy edit stages the broken gang and its replacement the
// same way, and names the Instance walk of the same order of the push and
// the edit.
var uncountedFailureWalksGenSwitch = map[string]string{
	"two-engine-gangs-surge-to-recreate-held-by-crash-at-start-then-fixed":                                           "two-gangs-surge-to-recreate-held-by-crash-at-start-then-fixed",
	"two-engine-gangs-surge-to-recreate-with-fix-held-by-crash-at-start":                                             "two-gangs-surge-to-recreate-with-fix-held-by-crash-at-start",
	"two-engine-gangs-surge-to-recreate-in-the-teardown-held-by-crash-at-start-then-fixed":                           "two-gangs-surge-to-recreate-in-the-teardown-held-by-crash-at-start-then-fixed",
	"two-engine-gangs-surge-to-recreate-with-fix-in-the-teardown-held-by-crash-at-start":                             "two-gangs-surge-to-recreate-with-fix-in-the-teardown-held-by-crash-at-start",
	"two-engine-gangs-surge-to-recreate-at-the-failure-held-by-crash-at-start-then-fixed":                            "two-gangs-surge-to-recreate-at-the-failure-held-by-crash-at-start-then-fixed",
	"two-engine-gangs-surge-to-recreate-with-fix-at-the-failure-held-by-crash-at-start":                              "two-gangs-surge-to-recreate-with-fix-at-the-failure-held-by-crash-at-start",
	"two-engine-gangs-surge-to-recreate-held-by-image-pull-fails-then-fixed":                                         "two-gangs-surge-to-recreate-held-by-image-pull-fails-then-fixed",
	"two-engine-gangs-surge-to-recreate-with-fix-held-by-image-pull-fails":                                           "two-gangs-surge-to-recreate-with-fix-held-by-image-pull-fails",
	"two-engine-gangs-surge-to-recreate-in-the-teardown-held-by-image-pull-fails-then-fixed":                         "two-gangs-surge-to-recreate-in-the-teardown-held-by-image-pull-fails-then-fixed",
	"two-engine-gangs-surge-to-recreate-with-fix-in-the-teardown-held-by-image-pull-fails":                           "two-gangs-surge-to-recreate-with-fix-in-the-teardown-held-by-image-pull-fails",
	"two-engine-gangs-surge-to-recreate-at-the-failure-held-by-image-pull-fails-then-fixed":                          "two-gangs-surge-to-recreate-at-the-failure-held-by-image-pull-fails-then-fixed",
	"two-engine-gangs-surge-to-recreate-with-fix-at-the-failure-held-by-image-pull-fails":                            "two-gangs-surge-to-recreate-with-fix-at-the-failure-held-by-image-pull-fails",
	"two-engine-gangs-surge-to-recreate-held-by-no-config-key-then-fixed":                                            "two-gangs-surge-to-recreate-held-by-no-config-key-then-fixed",
	"two-engine-gangs-surge-to-recreate-with-fix-held-by-no-config-key":                                              "two-gangs-surge-to-recreate-with-fix-held-by-no-config-key",
	"two-engine-gangs-surge-to-recreate-in-the-teardown-held-by-no-config-key-then-fixed":                            "two-gangs-surge-to-recreate-in-the-teardown-held-by-no-config-key-then-fixed",
	"two-engine-gangs-surge-to-recreate-with-fix-in-the-teardown-held-by-no-config-key":                              "two-gangs-surge-to-recreate-with-fix-in-the-teardown-held-by-no-config-key",
	"two-engine-gangs-surge-to-recreate-at-the-failure-held-by-no-config-key-then-fixed":                             "two-gangs-surge-to-recreate-at-the-failure-held-by-no-config-key-then-fixed",
	"two-engine-gangs-surge-to-recreate-with-fix-at-the-failure-held-by-no-config-key":                               "two-gangs-surge-to-recreate-with-fix-at-the-failure-held-by-no-config-key",
	"two-engine-gangs-surge-to-recreate-held-by-never-ready-then-fixed":                                              "two-gangs-surge-to-recreate-held-by-never-ready-then-fixed",
	"two-engine-gangs-surge-to-recreate-with-fix-held-by-never-ready":                                                "two-gangs-surge-to-recreate-with-fix-held-by-never-ready",
	"two-engine-gangs-surge-to-recreate-in-the-teardown-held-by-never-ready-then-fixed":                              "two-gangs-surge-to-recreate-in-the-teardown-held-by-never-ready-then-fixed",
	"two-engine-gangs-surge-to-recreate-with-fix-in-the-teardown-held-by-never-ready":                                "two-gangs-surge-to-recreate-with-fix-in-the-teardown-held-by-never-ready",
	"two-engine-gangs-surge-to-recreate-at-the-failure-held-by-never-ready-then-fixed":                               "two-gangs-surge-to-recreate-at-the-failure-held-by-never-ready-then-fixed",
	"two-engine-gangs-surge-to-recreate-with-fix-at-the-failure-held-by-never-ready":                                 "two-gangs-surge-to-recreate-with-fix-at-the-failure-held-by-never-ready",
	"two-engine-gangs-two-routers-surge-to-recreate-held-by-crash-at-start-then-fixed":                               "two-gangs-surge-to-recreate-held-by-crash-at-start-then-fixed",
	"two-engine-gangs-two-routers-surge-to-recreate-with-fix-held-by-crash-at-start":                                 "two-gangs-surge-to-recreate-with-fix-held-by-crash-at-start",
	"two-engine-gangs-two-routers-surge-to-recreate-in-the-teardown-held-by-crash-at-start-then-fixed":               "two-gangs-surge-to-recreate-in-the-teardown-held-by-crash-at-start-then-fixed",
	"two-engine-gangs-two-routers-surge-to-recreate-with-fix-in-the-teardown-held-by-crash-at-start":                 "two-gangs-surge-to-recreate-with-fix-in-the-teardown-held-by-crash-at-start",
	"two-engine-gangs-two-routers-surge-to-recreate-at-the-failure-held-by-crash-at-start-then-fixed":                "two-gangs-surge-to-recreate-at-the-failure-held-by-crash-at-start-then-fixed",
	"two-engine-gangs-two-routers-surge-to-recreate-with-fix-at-the-failure-held-by-crash-at-start":                  "two-gangs-surge-to-recreate-with-fix-at-the-failure-held-by-crash-at-start",
	"two-engine-gangs-two-routers-surge-to-recreate-held-by-image-pull-fails-then-fixed":                             "two-gangs-surge-to-recreate-held-by-image-pull-fails-then-fixed",
	"two-engine-gangs-two-routers-surge-to-recreate-with-fix-held-by-image-pull-fails":                               "two-gangs-surge-to-recreate-with-fix-held-by-image-pull-fails",
	"two-engine-gangs-two-routers-surge-to-recreate-in-the-teardown-held-by-image-pull-fails-then-fixed":             "two-gangs-surge-to-recreate-in-the-teardown-held-by-image-pull-fails-then-fixed",
	"two-engine-gangs-two-routers-surge-to-recreate-with-fix-in-the-teardown-held-by-image-pull-fails":               "two-gangs-surge-to-recreate-with-fix-in-the-teardown-held-by-image-pull-fails",
	"two-engine-gangs-two-routers-surge-to-recreate-at-the-failure-held-by-image-pull-fails-then-fixed":              "two-gangs-surge-to-recreate-at-the-failure-held-by-image-pull-fails-then-fixed",
	"two-engine-gangs-two-routers-surge-to-recreate-with-fix-at-the-failure-held-by-image-pull-fails":                "two-gangs-surge-to-recreate-with-fix-at-the-failure-held-by-image-pull-fails",
	"two-engine-gangs-two-routers-surge-to-recreate-held-by-no-config-key-then-fixed":                                "two-gangs-surge-to-recreate-held-by-no-config-key-then-fixed",
	"two-engine-gangs-two-routers-surge-to-recreate-with-fix-held-by-no-config-key":                                  "two-gangs-surge-to-recreate-with-fix-held-by-no-config-key",
	"two-engine-gangs-two-routers-surge-to-recreate-in-the-teardown-held-by-no-config-key-then-fixed":                "two-gangs-surge-to-recreate-in-the-teardown-held-by-no-config-key-then-fixed",
	"two-engine-gangs-two-routers-surge-to-recreate-with-fix-in-the-teardown-held-by-no-config-key":                  "two-gangs-surge-to-recreate-with-fix-in-the-teardown-held-by-no-config-key",
	"two-engine-gangs-two-routers-surge-to-recreate-at-the-failure-held-by-no-config-key-then-fixed":                 "two-gangs-surge-to-recreate-at-the-failure-held-by-no-config-key-then-fixed",
	"two-engine-gangs-two-routers-surge-to-recreate-with-fix-at-the-failure-held-by-no-config-key":                   "two-gangs-surge-to-recreate-with-fix-at-the-failure-held-by-no-config-key",
	"two-engine-gangs-two-routers-surge-to-recreate-held-by-never-ready-then-fixed":                                  "two-gangs-surge-to-recreate-held-by-never-ready-then-fixed",
	"two-engine-gangs-two-routers-surge-to-recreate-with-fix-held-by-never-ready":                                    "two-gangs-surge-to-recreate-with-fix-held-by-never-ready",
	"two-engine-gangs-two-routers-surge-to-recreate-in-the-teardown-held-by-never-ready-then-fixed":                  "two-gangs-surge-to-recreate-in-the-teardown-held-by-never-ready-then-fixed",
	"two-engine-gangs-two-routers-surge-to-recreate-with-fix-in-the-teardown-held-by-never-ready":                    "two-gangs-surge-to-recreate-with-fix-in-the-teardown-held-by-never-ready",
	"two-engine-gangs-two-routers-surge-to-recreate-at-the-failure-held-by-never-ready-then-fixed":                   "two-gangs-surge-to-recreate-at-the-failure-held-by-never-ready-then-fixed",
	"two-engine-gangs-two-routers-surge-to-recreate-with-fix-at-the-failure-held-by-never-ready":                     "two-gangs-surge-to-recreate-with-fix-at-the-failure-held-by-never-ready",
	"two-prefill-two-decode-gangs-two-routers-surge-to-recreate-held-by-crash-at-start-then-fixed":                   "two-gangs-surge-to-recreate-held-by-crash-at-start-then-fixed",
	"two-prefill-two-decode-gangs-two-routers-surge-to-recreate-with-fix-held-by-crash-at-start":                     "two-gangs-surge-to-recreate-with-fix-held-by-crash-at-start",
	"two-prefill-two-decode-gangs-two-routers-surge-to-recreate-in-the-teardown-held-by-crash-at-start-then-fixed":   "two-gangs-surge-to-recreate-in-the-teardown-held-by-crash-at-start-then-fixed",
	"two-prefill-two-decode-gangs-two-routers-surge-to-recreate-with-fix-in-the-teardown-held-by-crash-at-start":     "two-gangs-surge-to-recreate-with-fix-in-the-teardown-held-by-crash-at-start",
	"two-prefill-two-decode-gangs-two-routers-surge-to-recreate-at-the-failure-held-by-crash-at-start-then-fixed":    "two-gangs-surge-to-recreate-at-the-failure-held-by-crash-at-start-then-fixed",
	"two-prefill-two-decode-gangs-two-routers-surge-to-recreate-with-fix-at-the-failure-held-by-crash-at-start":      "two-gangs-surge-to-recreate-with-fix-at-the-failure-held-by-crash-at-start",
	"two-prefill-two-decode-gangs-two-routers-surge-to-recreate-held-by-image-pull-fails-then-fixed":                 "two-gangs-surge-to-recreate-held-by-image-pull-fails-then-fixed",
	"two-prefill-two-decode-gangs-two-routers-surge-to-recreate-with-fix-held-by-image-pull-fails":                   "two-gangs-surge-to-recreate-with-fix-held-by-image-pull-fails",
	"two-prefill-two-decode-gangs-two-routers-surge-to-recreate-in-the-teardown-held-by-image-pull-fails-then-fixed": "two-gangs-surge-to-recreate-in-the-teardown-held-by-image-pull-fails-then-fixed",
	"two-prefill-two-decode-gangs-two-routers-surge-to-recreate-with-fix-in-the-teardown-held-by-image-pull-fails":   "two-gangs-surge-to-recreate-with-fix-in-the-teardown-held-by-image-pull-fails",
	"two-prefill-two-decode-gangs-two-routers-surge-to-recreate-at-the-failure-held-by-image-pull-fails-then-fixed":  "two-gangs-surge-to-recreate-at-the-failure-held-by-image-pull-fails-then-fixed",
	"two-prefill-two-decode-gangs-two-routers-surge-to-recreate-with-fix-at-the-failure-held-by-image-pull-fails":    "two-gangs-surge-to-recreate-with-fix-at-the-failure-held-by-image-pull-fails",
	"two-prefill-two-decode-gangs-two-routers-surge-to-recreate-held-by-no-config-key-then-fixed":                    "two-gangs-surge-to-recreate-held-by-no-config-key-then-fixed",
	"two-prefill-two-decode-gangs-two-routers-surge-to-recreate-with-fix-held-by-no-config-key":                      "two-gangs-surge-to-recreate-with-fix-held-by-no-config-key",
	"two-prefill-two-decode-gangs-two-routers-surge-to-recreate-in-the-teardown-held-by-no-config-key-then-fixed":    "two-gangs-surge-to-recreate-in-the-teardown-held-by-no-config-key-then-fixed",
	"two-prefill-two-decode-gangs-two-routers-surge-to-recreate-with-fix-in-the-teardown-held-by-no-config-key":      "two-gangs-surge-to-recreate-with-fix-in-the-teardown-held-by-no-config-key",
	"two-prefill-two-decode-gangs-two-routers-surge-to-recreate-at-the-failure-held-by-no-config-key-then-fixed":     "two-gangs-surge-to-recreate-at-the-failure-held-by-no-config-key-then-fixed",
	"two-prefill-two-decode-gangs-two-routers-surge-to-recreate-with-fix-at-the-failure-held-by-no-config-key":       "two-gangs-surge-to-recreate-with-fix-at-the-failure-held-by-no-config-key",
	"two-prefill-two-decode-gangs-two-routers-surge-to-recreate-held-by-never-ready-then-fixed":                      "two-gangs-surge-to-recreate-held-by-never-ready-then-fixed",
	"two-prefill-two-decode-gangs-two-routers-surge-to-recreate-with-fix-held-by-never-ready":                        "two-gangs-surge-to-recreate-with-fix-held-by-never-ready",
	"two-prefill-two-decode-gangs-two-routers-surge-to-recreate-in-the-teardown-held-by-never-ready-then-fixed":      "two-gangs-surge-to-recreate-in-the-teardown-held-by-never-ready-then-fixed",
	"two-prefill-two-decode-gangs-two-routers-surge-to-recreate-with-fix-in-the-teardown-held-by-never-ready":        "two-gangs-surge-to-recreate-with-fix-in-the-teardown-held-by-never-ready",
	"two-prefill-two-decode-gangs-two-routers-surge-to-recreate-at-the-failure-held-by-never-ready-then-fixed":       "two-gangs-surge-to-recreate-at-the-failure-held-by-never-ready-then-fixed",
	"two-prefill-two-decode-gangs-two-routers-surge-to-recreate-with-fix-at-the-failure-held-by-never-ready":         "two-gangs-surge-to-recreate-with-fix-at-the-failure-held-by-never-ready",

	// A missing key before a policy edit: the replacement gang waits on the key too.
	"two-engine-gangs-rolling-highest-engine-without-its-config-key-policy-none-to-recreate-instance-as-the-push-lands":             "two-gangs-broken-config-key-kept-away-policy-none-to-recreate-instance-as-the-push-lands",
	"two-engine-gangs-rolling-highest-engine-without-its-config-key-policy-none-to-recreate-instance-with-the-push":                 "two-gangs-broken-config-key-kept-away-policy-none-to-recreate-instance-with-the-push",
	"two-engine-gangs-two-routers-rolling-highest-engine-without-its-config-key-policy-none-to-recreate-instance-as-the-push-lands": "two-gangs-broken-config-key-kept-away-policy-none-to-recreate-instance-as-the-push-lands",
	"two-engine-gangs-two-routers-rolling-highest-engine-without-its-config-key-policy-none-to-recreate-instance-with-the-push":     "two-gangs-broken-config-key-kept-away-policy-none-to-recreate-instance-with-the-push",
}

func init() {
	for walk, twin := range uncountedFailureWalksGenSwitch {
		uncountedFailureWalks[walk] = twin
	}
}
