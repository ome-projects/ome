package types

// NeverServed reports whether an instance has neither a running revision nor a recorded entry into Ready.
// A recreate can clear the revision while keeping the time the instance entered Ready.
func NeverServed(row *InstanceStatus) bool {
	return row == nil || (row.RunningRevision == "" && row.ReadySince == nil)
}

// ReplacementRow identifies the second row of a gang surge or a move. Both rows represent one instance.
func ReplacementRow(row *InstanceStatus) bool {
	if row == nil || row.Operation == nil {
		return false
	}
	return row.Operation.Step == UpdateStepGangSurgeTarget ||
		(row.Operation.Type == InstanceOperationMigrate && row.Phase != InstancePhaseMigrating)
}

// UnavailableServingInstances counts outages among the requested instances that have served.
// The returned indexes have a serving replacement. Both rows supply one instance's capacity.
// The caller supplies the published serving count and the per-row test that produced it.
func UnavailableServingInstances(rows []InstanceStatus, desired, serving int32, serves func(*InstanceStatus) bool) (int32, map[int32]bool) {
	if len(rows) == 0 {
		return max(desired-serving, 0), nil
	}
	replacements := make(map[int32]bool)
	for i := range rows {
		row := &rows[i]
		if ReplacementRow(row) && serves(row) {
			replacements[row.Index] = true
		}
	}
	var served int32
	var covered map[int32]bool
	if len(replacements) > 0 {
		covered = make(map[int32]bool, len(replacements))
	}
	for i := range rows {
		row := &rows[i]
		if ReplacementRow(row) {
			continue
		}
		servingNow := serves(row)
		if op := row.Operation; op != nil && op.SurgeIndex != nil && replacements[*op.SurgeIndex] {
			covered[row.Index] = true
			if servingNow {
				serving--
			}
		}
		if !NeverServed(row) || servingNow || covered[row.Index] {
			served++
		}
	}
	return max(min(served, desired)-serving, 0), covered
}
