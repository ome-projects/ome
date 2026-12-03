package controllerconfig

// Lifecycle settings control how the operator updates and repairs workloads.

func int32Pointer(value int32) *int32 {
	return &value
}

func stringPointer(value string) *string {
	return &value
}
