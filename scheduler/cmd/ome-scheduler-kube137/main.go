//go:build kube137

// Command ome-scheduler-kube137 runs the Kubernetes 1.37 scheduler with OMEGangPack.
package main

import (
	"os"

	"k8s.io/component-base/cli"
	_ "k8s.io/component-base/metrics/prometheus/clientgo"
	"k8s.io/kubernetes/cmd/kube-scheduler/app"

	"sigs.k8s.io/ome/scheduler/pkg/plugins/gangpack"
)

func main() {
	os.Exit(cli.Run(app.NewSchedulerCommand(app.WithPlugin(gangpack.Name, gangpack.NewKube137))))
}
