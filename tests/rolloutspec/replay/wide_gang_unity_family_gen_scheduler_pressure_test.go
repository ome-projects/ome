// The gen-scheduler-pressure family's rows of the table, written from the walks' facts.

package replay_test

// The walks of gen-scheduler-pressure: two or three gangs of two or four
// pods roll in a cluster that has room for exactly the pods the roll may
// run. Every walk is read for the gang's unity, at two and four pods a
// gang: no gang holds live pods of two versions or more pods than its
// width. That holds while a deleted gang leaves one pod a second, while a
// new gang is bound in part, and while a lost worker is still listed. The
// walks are the family's roll-end list, so this file holds no list of its
// own.
func init() {
	wideGangUnityWalks = append(wideGangUnityWalks, rollEndScenariosGenSchedulerPressure...)
}
