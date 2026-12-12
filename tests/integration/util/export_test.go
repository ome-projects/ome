package util

// AdvancePod lets a test deliver one kubelet observation at a chosen point.
var AdvancePod = (*PodKubeletSimulator).advance
