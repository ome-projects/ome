package common

import (
	"context"

	"github.com/go-logr/logr"
	"github.com/pkg/errors"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/controllerconfig"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/autoscaler"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/multinode"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/pdb"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/raw"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/status"
)

// DeploymentReconciler handles common deployment reconciliation logic
type DeploymentReconciler struct {
	Client        client.Client
	APIReader     client.Reader
	Clientset     kubernetes.Interface
	Scheme        *runtime.Scheme
	StatusManager *status.StatusReconciler
	ScrapeConfig  controllerconfig.PodMonitorConfig
	Log           logr.Logger
	// PodOnlyAnnotationPrefixes selects inherited annotations for the pod templates.
	PodOnlyAnnotationPrefixes []string
	// DeployConfig supplies the port and probe defaults for the serving container.
	DeployConfig *controllerconfig.DeployConfig
	// AutoscalerDefaults carries the configured replica and CPU defaults.
	AutoscalerDefaults autoscaler.Defaults
}

// ReconcileRawDeployment handles raw Kubernetes deployment
func (r *DeploymentReconciler) ReconcileRawDeployment(
	ctx context.Context,
	isvc *v1beta1.InferenceService,
	objectMeta metav1.ObjectMeta,
	podSpec *v1.PodSpec,
	componentSpec *v1beta1.ComponentExtensionSpec,
	componentType v1beta1.ComponentType,
	resolved autoscaler.RawResolved,
	pdbRequest pdb.Request,
) (ctrl.Result, error) {
	// The synthetic Engine spec carries component settings to the Raw
	// Deployment and Service builders.
	inferenceServiceSpec := &v1beta1.InferenceServiceSpec{
		Engine: &v1beta1.EngineSpec{
			ComponentExtensionSpec: *componentSpec,
		},
	}

	// On a policy hold the pass block is nil while the last-known-good
	// scaler may still be live and writing spec.replicas. The Deployment
	// builder treats nil as class None (controller-owned count, pinned to
	// the declared floor), which would fight the frozen scaler — so a hold
	// hands the builder an External-class marker: an external writer owns
	// the count, preserve the live value.
	builderAutoscaler := resolved.Autoscaler
	if resolved.Hold {
		builderAutoscaler = &v1beta1.ComponentAutoscaler{Class: v1beta1.AutoscalerExternal}
	}
	reconciler, err := raw.NewRawKubeReconciler(r.Client, r.APIReader, r.Clientset, r.Scheme, pdbRequest, objectMeta, inferenceServiceSpec, podSpec, builderAutoscaler, r.PodOnlyAnnotationPrefixes, r.ScrapeConfig, r.DeployConfig)
	if err != nil {
		return ctrl.Result{}, errors.Wrapf(err, "failed to create RawKubeReconciler for %s", componentType)
	}

	if err := r.setRawReferences(isvc, reconciler); err != nil {
		return ctrl.Result{}, err
	}

	deployment, err := reconciler.Reconcile(ctx)
	if err != nil {
		return ctrl.Result{}, errors.Wrapf(err, "failed to reconcile %s", componentType)
	}
	var result ctrl.Result
	if err := autoscaler.DispatchForRawComponent(ctx, autoscaler.RawDispatchInput{
		Client:             r.Client,
		Scheme:             r.Scheme,
		ISVC:               isvc,
		ComponentMeta:      objectMeta,
		ResolvedAutoscaler: resolved.Autoscaler,
		ComponentExt:       componentSpec,
		Defaults:           r.AutoscalerDefaults,
		PolicySourced:      resolved.FromPolicy,
		PolicyHold:         resolved.Hold,
	}); err != nil {
		if !autoscaler.IsTransitionPending(err) {
			return ctrl.Result{}, errors.Wrapf(err, "failed to dispatch autoscaler for raw %s", componentType)
		}
		// A switch between an HPA and a KEDA ScaledObject that waits for KEDA,
		// or for a deletion, requeues through the rate limiter instead of
		// failing, so the status below is still propagated.
		r.Log.Info("Autoscaler switch in progress", "inferenceService", isvc.Name, "namespace", isvc.Namespace, "component", componentType, "detail", err.Error())
		result.Requeue = true
	}

	r.StatusManager.PropagateRawStatus(&isvc.Status, componentType, deployment, reconciler.URL)
	return result, nil
}

// ReconcileMultiNodeDeployment handles multi-node deployment using LeaderWorkerSet
func (r *DeploymentReconciler) ReconcileMultiNodeDeployment(
	isvc *v1beta1.InferenceService,
	objectMeta metav1.ObjectMeta,
	leaderPodSpec *v1.PodSpec,
	workerSize int,
	workerPodSpec *v1.PodSpec,
	componentSpec *v1beta1.ComponentExtensionSpec,
	componentType v1beta1.ComponentType,
) (ctrl.Result, error) {
	r.Log.Info("Reconciling multi-node deployment", "component", componentType, "inferenceService", isvc.Name)

	reconciler, err := multinode.NewMultiNodeReconciler(r.Client, r.Clientset, r.Scheme, objectMeta, componentSpec, leaderPodSpec, workerSize, workerPodSpec, r.PodOnlyAnnotationPrefixes, r.ScrapeConfig, r.DeployConfig)
	if err != nil {
		return ctrl.Result{}, errors.Wrapf(err, "failed to create MultiNodeReconciler for %s", componentType)
	}

	if err := r.setMultiNodeReferences(isvc, reconciler); err != nil {
		return ctrl.Result{}, err
	}

	lws, err := reconciler.Reconcile()
	if err != nil {
		return ctrl.Result{}, errors.Wrapf(err, "failed to reconcile %s", componentType)
	}

	r.StatusManager.PropagateMultiNodeStatus(&isvc.Status, componentType, lws, reconciler.URL)
	return ctrl.Result{}, nil
}

// setRawReferences sets the necessary references for raw deployment
func (r *DeploymentReconciler) setRawReferences(isvc *v1beta1.InferenceService, reconciler *raw.RawKubeReconciler) error {
	if err := controllerutil.SetControllerReference(isvc, reconciler.Deployment.Deployment, r.Scheme); err != nil {
		return errors.Wrapf(err, "failed to set deployment owner reference")
	}
	if err := controllerutil.SetControllerReference(isvc, reconciler.Service.Service, r.Scheme); err != nil {
		return errors.Wrapf(err, "failed to set service owner reference")
	}
	if err := controllerutil.SetControllerReference(isvc, reconciler.PodMonitor.PodMonitor, r.Scheme); err != nil {
		return errors.Wrapf(err, "failed to set podmonitor owner reference")
	}
	return nil
}

// setMultiNodeReferences sets the necessary references for multi-node deployment
func (r *DeploymentReconciler) setMultiNodeReferences(isvc *v1beta1.InferenceService, mnr *multinode.MultiNodeReconciler) error {
	err := controllerutil.SetControllerReference(isvc, mnr.LWS.LWS, r.Scheme)
	if err != nil {
		return errors.Wrapf(err, "failed to set lws owner reference")
	}
	if err := controllerutil.SetControllerReference(isvc, mnr.Service.Service, r.Scheme); err != nil {
		return errors.Wrapf(err, "failed to set service owner reference")
	}
	if err := controllerutil.SetControllerReference(isvc, mnr.PodMonitor.PodMonitor, r.Scheme); err != nil {
		return errors.Wrapf(err, "failed to set podmonitor owner reference")
	}
	return nil
}
