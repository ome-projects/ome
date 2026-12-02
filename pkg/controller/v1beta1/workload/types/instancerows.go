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

// UnavailableServingInstances counts outages among requested instances that have served, directly or through a replacement.
// With no rows it counts the requested capacity missing from the published serving count.
// The per-row check must match that count. The returned indexes identify sources with serving replacements.
func UnavailableServingInstances(rows []InstanceStatus, desired, serving int32, serves func(*InstanceStatus) bool) (int32, map[int32]bool) {
	if len(rows) == 0 {
		return max(desired-serving, 0), nil
	}
	replacements := servingReplacementIndexes(rows, serves)
	count := servingInstanceCount{serving: serving}
	if len(replacements) > 0 {
		count.covered = make(map[int32]bool, len(replacements))
	}
	for i := range rows {
		row := &rows[i]
		if !ReplacementRow(row) {
			count.addSource(row, serves(row), replacements)
		}
	}
	return max(min(count.served, desired)-count.serving, 0), count.covered
}

// servingReplacementIndexes checks replacement rows first so a source can name one anywhere in the slice.
func servingReplacementIndexes(rows []InstanceStatus, serves func(*InstanceStatus) bool) map[int32]bool {
	replacements := make(map[int32]bool)
	for i := range rows {
		row := &rows[i]
		if ReplacementRow(row) && serves(row) {
			replacements[row.Index] = true
		}
	}
	return replacements
}

type servingInstanceCount struct {
	served  int32
	serving int32
	covered map[int32]bool
}

// addSource counts sources with past or present service, including service supplied by a replacement.
// When both serve, the published count includes the same instance twice.
func (count *servingInstanceCount) addSource(row *InstanceStatus, servingNow bool, replacements map[int32]bool) {
	if hasServingReplacement(row.Operation, replacements) {
		count.covered[row.Index] = true
		if servingNow {
			count.serving--
		}
	}
	if !NeverServed(row) || servingNow || count.covered[row.Index] {
		count.served++
	}
}

// hasServingReplacement reports whether the operation names a replacement that supplies capacity.
func hasServingReplacement(operation *InstanceOperation, replacements map[int32]bool) bool {
	return operation != nil && operation.SurgeIndex != nil && replacements[*operation.SurgeIndex]
}
