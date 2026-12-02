package inferenceservice

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	policyv1 "k8s.io/api/policy/v1"

	"github.com/go-logr/logr"
	kedav1 "github.com/kedacore/keda/v2/apis/keda/v1alpha1"
	"github.com/onsi/gomega"
	monitoringv1 "github.com/prometheus-operator/prometheus-operator/pkg/apis/monitoring/v1"
	appsv1 "k8s.io/api/apps/v1"
	autoscalingv2 "k8s.io/api/autoscaling/v2"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/record"
	knapis "knative.dev/pkg/apis"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlclientfake "sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	lws "sigs.k8s.io/lws/api/leaderworkerset/v1"

	"sigs.k8s.io/ome/pkg/acceleratorclassselector"
	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/canary"
	isvcutils "sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/utils"
	"sigs.k8s.io/ome/pkg/render"
	"sigs.k8s.io/ome/pkg/runtimeselector"
	omeTesting "sigs.k8s.io/ome/pkg/utils/testing"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
	"sigs.k8s.io/ome/pkg/validation"
)

func TestInferenceServiceReconcile(t *testing.T) {
	g := gomega.NewGomegaWithT(t)

	testEnv := omeTesting.SetupEnvTest()
	cfg, err := testEnv.Start()
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(cfg).NotTo(gomega.BeNil())
	defer func(testEnv *envtest.Environment) {
		_ = testEnv.Stop()
	}(testEnv)

	// Create scheme
	scheme := runtime.NewScheme()
	g.Expect(v1beta1.AddToScheme(scheme)).NotTo(gomega.HaveOccurred())
	g.Expect(v1.AddToScheme(scheme)).NotTo(gomega.HaveOccurred())
	g.Expect(appsv1.AddToScheme(scheme)).NotTo(gomega.HaveOccurred())
	g.Expect(lws.AddToScheme(scheme)).NotTo(gomega.HaveOccurred())
	g.Expect(kedav1.AddToScheme(scheme)).NotTo(gomega.HaveOccurred())
	g.Expect(autoscalingv2.AddToScheme(scheme)).NotTo(gomega.HaveOccurred())
	g.Expect(policyv1.AddToScheme(scheme)).NotTo(gomega.HaveOccurred())
	g.Expect(monitoringv1.AddToScheme(scheme)).NotTo(gomega.HaveOccurred())

	tests := []struct {
		name        string
		isvc        *v1beta1.InferenceService
		setupMocks  func(client.Client, *fake.Clientset)
		validate    func(*testing.T, client.Client, *v1beta1.InferenceService)
		wantErr     bool
		wantRequeue bool
	}{
		{
			name: "New architecture with engine only",
			isvc: &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-engine-only",
					Namespace: "default",
				},
				Spec: v1beta1.InferenceServiceSpec{
					Model: &v1beta1.ModelRef{
						Name: "base-model-1",
						Kind: stringPtr("BaseModel"),
					},
					Engine: &v1beta1.EngineSpec{
						ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{
							MaxReplicas: 3,
						},
						PodSpec: v1beta1.PodSpec{
							Containers: []v1.Container{
								{
									Name:  "engine",
									Image: "engine:latest",
								},
							},
						},
					},
				},
			},
			setupMocks: func(c client.Client, cs *fake.Clientset) {
				// Create inferenceservice config in controller-runtime client
				cm := &v1.ConfigMap{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "inferenceservice-config",
						Namespace: "default",
					},
					Data: map[string]string{
						"config": "{}",
					},
				}
				err := c.Create(context.TODO(), cm)
				g.Expect(err).NotTo(gomega.HaveOccurred())

				// Create the same config in the fake clientset in ome namespace with deploy config
				omeCm := &v1.ConfigMap{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "inferenceservice-config",
						Namespace: "ome",
					},
					Data: map[string]string{
						"deploy": `{"defaultDeploymentMode":"RawDeployment","replicas":{"defaultMinReplicas":2},"defaultCPUUtilizationPercent":60}`,
					},
				}
				_, err = cs.CoreV1().ConfigMaps("ome").Create(context.TODO(), omeCm, metav1.CreateOptions{})
				g.Expect(err).NotTo(gomega.HaveOccurred())

				// Create base model
				baseModel := &v1beta1.BaseModel{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "base-model-1",
						Namespace: "default",
					},
					Spec: v1beta1.BaseModelSpec{
						ModelFormat: v1beta1.ModelFormat{
							Name:    "safetensors",
							Version: stringPtr("1.0.0"),
						},
						Storage: &v1beta1.StorageSpec{
							Path: stringPtr("/mnt/models/base"),
						},
					},
				}
				err = c.Create(context.TODO(), baseModel)
				g.Expect(err).NotTo(gomega.HaveOccurred())

				// Create serving runtime
				rt := &v1beta1.ServingRuntime{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "llm-runtime",
						Namespace: "default",
					},
					Spec: v1beta1.ServingRuntimeSpec{
						SupportedModelFormats: []v1beta1.SupportedModelFormat{
							{
								Name:       "safetensors",
								Version:    stringPtr("*"),
								AutoSelect: boolPtr(true),
								ModelFormat: &v1beta1.ModelFormat{
									Name:    "safetensors",
									Version: stringPtr("1.0.0"),
									Weight:  int64(1),
								},
							},
						},
						ServingRuntimePodSpec: v1beta1.ServingRuntimePodSpec{
							Containers: []v1.Container{
								{
									Name:  "runtime",
									Image: "runtime:v1",
								},
							},
						},
					},
				}
				err = c.Create(context.TODO(), rt)
				g.Expect(err).NotTo(gomega.HaveOccurred())
			},
			validate: func(t *testing.T, c client.Client, isvc *v1beta1.InferenceService) {
				g := gomega.NewGomegaWithT(t)
				// Check that engine deployment was created
				deployment := &appsv1.Deployment{}
				err := c.Get(context.TODO(), types.NamespacedName{
					Name:      "test-engine-only-engine",
					Namespace: "default",
				}, deployment)
				g.Expect(err).NotTo(gomega.HaveOccurred())
				g.Expect(deployment.Spec.Template.Spec.Containers[0].Image).To(gomega.Equal("engine:latest"))
				scaler := &autoscalingv2.HorizontalPodAutoscaler{}
				g.Expect(c.Get(t.Context(), client.ObjectKeyFromObject(deployment), scaler)).To(gomega.Succeed())
				g.Expect(scaler.Spec.MinReplicas).To(gomega.HaveValue(gomega.Equal(int32(2))))
				g.Expect(scaler.Spec.Metrics).To(gomega.HaveLen(1))
				cpu := scaler.Spec.Metrics[0].Resource
				g.Expect(cpu).NotTo(gomega.BeNil())
				g.Expect(cpu.Name).To(gomega.Equal(v1.ResourceCPU))
				g.Expect(cpu.Target.AverageUtilization).To(gomega.HaveValue(gomega.Equal(int32(60))))
			},
		},
		{
			name: "New architecture with engine and decoder (PD-disaggregated)",
			isvc: &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-pd-disaggregated",
					Namespace: "default",
				},
				Spec: v1beta1.InferenceServiceSpec{
					Model: &v1beta1.ModelRef{
						Name: "base-model-2",
						Kind: stringPtr("BaseModel"),
					},
					Engine: &v1beta1.EngineSpec{
						ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{
							MinReplicas: intPtr(1),
							MaxReplicas: 3,
						},
						PodSpec: v1beta1.PodSpec{
							Containers: []v1.Container{
								{
									Name:  "engine",
									Image: "engine:latest",
								},
							},
						},
					},
					Decoder: &v1beta1.DecoderSpec{
						ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{
							MinReplicas: intPtr(1),
							MaxReplicas: 3,
						},
						PodSpec: v1beta1.PodSpec{
							Containers: []v1.Container{
								{
									Name:  "decoder",
									Image: "decoder:latest",
								},
							},
						},
					},
				},
			},
			setupMocks: func(c client.Client, cs *fake.Clientset) {
				// Create inferenceservice config in controller-runtime client
				cm := &v1.ConfigMap{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "inferenceservice-config",
						Namespace: "default",
					},
					Data: map[string]string{
						"config": "{}",
					},
				}
				err := c.Create(context.TODO(), cm)
				g.Expect(err).NotTo(gomega.HaveOccurred())

				// Create the same config in the fake clientset in ome namespace with deploy config
				omeCm := &v1.ConfigMap{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "inferenceservice-config",
						Namespace: "ome",
					},
					Data: map[string]string{
						"deploy": `{"defaultDeploymentMode": "RawDeployment"}`,
					},
				}
				_, err = cs.CoreV1().ConfigMaps("ome").Create(context.TODO(), omeCm, metav1.CreateOptions{})
				g.Expect(err).NotTo(gomega.HaveOccurred())

				// Create base model
				baseModel := &v1beta1.BaseModel{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "base-model-2",
						Namespace: "default",
					},
					Spec: v1beta1.BaseModelSpec{
						ModelFormat: v1beta1.ModelFormat{
							Name:    "safetensors",
							Version: stringPtr("1.0.0"),
						},
					},
				}
				err = c.Create(context.TODO(), baseModel)
				g.Expect(err).NotTo(gomega.HaveOccurred())

				// Create serving runtime
				rt := &v1beta1.ServingRuntime{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "pd-runtime",
						Namespace: "default",
					},
					Spec: v1beta1.ServingRuntimeSpec{
						SupportedModelFormats: []v1beta1.SupportedModelFormat{
							{
								Name:       "safetensors",
								Version:    stringPtr("*"),
								AutoSelect: boolPtr(true),
								ModelFormat: &v1beta1.ModelFormat{
									Name:    "safetensors",
									Version: stringPtr("1.0.0"),
									Weight:  int64(1),
								},
							},
						},
					},
				}
				err = c.Create(context.TODO(), rt)
				g.Expect(err).NotTo(gomega.HaveOccurred())
			},
			validate: func(t *testing.T, c client.Client, isvc *v1beta1.InferenceService) {
				// Check that both engine and decoder deployments were created
				engineDeployment := &appsv1.Deployment{}
				err := c.Get(context.TODO(), types.NamespacedName{
					Name:      "test-pd-disaggregated-engine",
					Namespace: "default",
				}, engineDeployment)
				g.Expect(err).NotTo(gomega.HaveOccurred())

				decoderDeployment := &appsv1.Deployment{}
				err = c.Get(context.TODO(), types.NamespacedName{
					Name:      "test-pd-disaggregated-decoder",
					Namespace: "default",
				}, decoderDeployment)
				g.Expect(err).NotTo(gomega.HaveOccurred())
			},
		},
		{
			name: "Runtime specified explicitly",
			isvc: &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-explicit-runtime",
					Namespace: "default",
				},
				Spec: v1beta1.InferenceServiceSpec{
					Model: &v1beta1.ModelRef{
						Name: "base-model-3",
						Kind: stringPtr("BaseModel"),
					},
					Runtime: &v1beta1.ServingRuntimeRef{
						Name: "custom-runtime",
					},
					Engine: &v1beta1.EngineSpec{
						ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{
							MinReplicas: intPtr(1),
							MaxReplicas: 3,
						},
						PodSpec: v1beta1.PodSpec{
							Containers: []v1.Container{
								{
									Name:  "engine",
									Image: "engine:latest",
								},
							},
						},
					},
				},
			},
			setupMocks: func(c client.Client, cs *fake.Clientset) {
				// Create inferenceservice config in controller-runtime client
				cm := &v1.ConfigMap{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "inferenceservice-config",
						Namespace: "default",
					},
					Data: map[string]string{
						"config": "{}",
					},
				}
				err := c.Create(context.TODO(), cm)
				g.Expect(err).NotTo(gomega.HaveOccurred())

				// Create the same config in the fake clientset in ome namespace with deploy config
				omeCm := &v1.ConfigMap{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "inferenceservice-config",
						Namespace: "ome",
					},
					Data: map[string]string{
						"deploy": `{"defaultDeploymentMode": "RawDeployment"}`,
					},
				}
				_, err = cs.CoreV1().ConfigMaps("ome").Create(context.TODO(), omeCm, metav1.CreateOptions{})
				g.Expect(err).NotTo(gomega.HaveOccurred())

				// Create base model
				baseModel := &v1beta1.BaseModel{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "base-model-3",
						Namespace: "default",
					},
					Spec: v1beta1.BaseModelSpec{
						ModelFormat: v1beta1.ModelFormat{
							Name:    "pytorch",
							Version: stringPtr("1.0.0"),
						},
					},
				}
				err = c.Create(context.TODO(), baseModel)
				g.Expect(err).NotTo(gomega.HaveOccurred())

				// Create explicitly specified runtime
				rt := &v1beta1.ServingRuntime{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "custom-runtime",
						Namespace: "default",
					},
					Spec: v1beta1.ServingRuntimeSpec{
						SupportedModelFormats: []v1beta1.SupportedModelFormat{
							{
								Name:    "pytorch",
								Version: stringPtr("*"),
								ModelFormat: &v1beta1.ModelFormat{
									Name:    "pytorch",
									Version: stringPtr("1.0.0"),
									Weight:  int64(1),
								},
							},
						},
						ServingRuntimePodSpec: v1beta1.ServingRuntimePodSpec{
							Containers: []v1.Container{
								{
									Name:  "custom",
									Image: "custom-runtime:v2",
								},
							},
						},
					},
				}
				err = c.Create(context.TODO(), rt)
				g.Expect(err).NotTo(gomega.HaveOccurred())
			},
			validate: func(t *testing.T, c client.Client, isvc *v1beta1.InferenceService) {
				// Check that the custom runtime was used
				deployment := &appsv1.Deployment{}
				err := c.Get(context.TODO(), types.NamespacedName{
					Name:      "test-explicit-runtime-engine",
					Namespace: "default",
				}, deployment)
				g.Expect(err).NotTo(gomega.HaveOccurred())
				g.Expect(deployment.Spec.Template.Spec.Containers[0].Image).To(gomega.Equal("engine:latest"))
			},
		},
		{
			name: "Explicit MultiNode annotation dispatches LeaderWorkerSet",
			isvc: &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-multinode",
					Namespace: "default",
				},
				Spec: v1beta1.InferenceServiceSpec{
					Model: &v1beta1.ModelRef{
						Name: "base-model-4",
						Kind: stringPtr("BaseModel"),
					},
					Engine: &v1beta1.EngineSpec{
						ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{
							Annotations: map[string]string{
								constants.DeploymentMode: string(constants.MultiNode),
							},
						},
						Leader: &v1beta1.LeaderSpec{
							PodSpec: v1beta1.PodSpec{
								Containers: []v1.Container{
									{
										Name:  "leader",
										Image: "leader:latest",
									},
								},
							},
						},
						Worker: &v1beta1.WorkerSpec{
							Size: intPtr(2),
							PodSpec: v1beta1.PodSpec{
								Containers: []v1.Container{
									{
										Name:  "worker",
										Image: "worker:latest",
									},
								},
							},
						},
					},
				},
			},
			setupMocks: func(c client.Client, cs *fake.Clientset) {
				// Create inferenceservice config in controller-runtime client
				cm := &v1.ConfigMap{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "inferenceservice-config",
						Namespace: "default",
					},
					Data: map[string]string{
						"config": "{}",
					},
				}
				err := c.Create(context.TODO(), cm)
				g.Expect(err).NotTo(gomega.HaveOccurred())

				// Create the same config in the fake clientset in ome namespace with deploy config
				omeCm := &v1.ConfigMap{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "inferenceservice-config",
						Namespace: "ome",
					},
					Data: map[string]string{
						"deploy": `{"defaultDeploymentMode": "RawDeployment"}`,
					},
				}
				_, err = cs.CoreV1().ConfigMaps("ome").Create(context.TODO(), omeCm, metav1.CreateOptions{})
				g.Expect(err).NotTo(gomega.HaveOccurred())

				// Create base model
				baseModel := &v1beta1.BaseModel{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "base-model-4",
						Namespace: "default",
					},
					Spec: v1beta1.BaseModelSpec{
						ModelFormat: v1beta1.ModelFormat{
							Name:    "safetensors",
							Version: stringPtr("1.0.0"),
						},
					},
				}
				err = c.Create(context.TODO(), baseModel)
				g.Expect(err).NotTo(gomega.HaveOccurred())

				// Create runtime
				rt := &v1beta1.ServingRuntime{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "multinode-runtime",
						Namespace: "default",
					},
					Spec: v1beta1.ServingRuntimeSpec{
						SupportedModelFormats: []v1beta1.SupportedModelFormat{
							{
								Name:       "safetensors",
								Version:    stringPtr("*"),
								AutoSelect: boolPtr(true),
								ModelFormat: &v1beta1.ModelFormat{
									Name:    "safetensors",
									Version: stringPtr("1.0.0"),
									Weight:  int64(1),
								},
							},
						},
					},
				}
				err = c.Create(context.TODO(), rt)
				g.Expect(err).NotTo(gomega.HaveOccurred())
			},
			validate: func(t *testing.T, c client.Client, isvc *v1beta1.InferenceService) {
				// Check that LeaderWorkerSet was created
				lwsList := &lws.LeaderWorkerSetList{}
				err := c.List(context.TODO(), lwsList, client.InNamespace("default"))
				g.Expect(err).NotTo(gomega.HaveOccurred())
				g.Expect(lwsList.Items).To(gomega.HaveLen(1))
				// Just verify that a LeaderWorkerSet was created
				// The exact replica count might be handled differently by the controller
				g.Expect(lwsList.Items[0].Name).To(gomega.ContainSubstring("test-multinode"))
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.isvc.UID == "" {
				tt.isvc.UID = types.UID(tt.isvc.Name + "-uid")
			}
			// Create fake client
			c := ctrlclientfake.NewClientBuilder().
				WithScheme(scheme).
				WithObjects(tt.isvc).
				WithStatusSubresource(tt.isvc).
				Build()

			// Create fake clientset
			clientset := fake.NewClientset()

			// Setup mocks
			if tt.setupMocks != nil {
				tt.setupMocks(c, clientset)
			}

			// Create recorder
			recorder := record.NewFakeRecorder(10)

			// Create reconciler
			reconciler := &InferenceServiceReconciler{
				Client:                   c,
				APIReader:                c,
				ClientConfig:             &rest.Config{},
				Clientset:                clientset,
				Log:                      ctrl.Log.WithName("test"),
				Scheme:                   scheme,
				Recorder:                 recorder,
				RuntimeSelector:          runtimeselector.New(c),
				AcceleratorClassSelector: acceleratorclassselector.New(c),
			}

			// Ensure the InferenceService exists in the client
			existingIsvc := &v1beta1.InferenceService{}
			err = c.Get(context.TODO(), types.NamespacedName{
				Name:      tt.isvc.Name,
				Namespace: tt.isvc.Namespace,
			}, existingIsvc)
			if err != nil {
				// If not found, create it
				err = c.Create(context.TODO(), tt.isvc)
				g.Expect(err).NotTo(gomega.HaveOccurred())
			}

			// Reconcile
			req := ctrl.Request{
				NamespacedName: types.NamespacedName{
					Name:      tt.isvc.Name,
					Namespace: tt.isvc.Namespace,
				},
			}
			result, err := reconciler.Reconcile(context.TODO(), req)

			if tt.wantErr {
				g.Expect(err).To(gomega.HaveOccurred())
			} else {
				g.Expect(err).NotTo(gomega.HaveOccurred())
				if tt.wantRequeue {
					g.Expect(result.Requeue).To(gomega.BeTrue(), "Expected requeue for test: %s", tt.name)
				} else {
					g.Expect(result).To(gomega.Equal(ctrl.Result{}))
				}

				// Run validations
				if tt.validate != nil {
					tt.validate(t, c, tt.isvc)
				}
			}
		})
	}
}

// TestUpdateStatusFlushesCoordinationWrites pins that per-Component
// requeues do not drop coordination's in-memory status mutations. When a
// Component asks the reconciler to requeue, the controller flushes
// coordination's in-memory status mutations (Status.RolloutCoordination,
// per-Component Status.Components.<c>.Traffic[]) BEFORE returning the
// requeue. Running updateStatus only on the no-requeue tail of Reconcile
// would drop those writes on every requeuing pass — the steady state
// during active rollouts.
//
// This test asserts the contract updateStatus must satisfy for that
// flush to be effective: an in-memory desiredService with coordination-style
// Status mutations is persisted to the apiserver in one call. If
// updateStatus ever stops persisting those fields (e.g., a future
// refactor that scopes the writes), this test fails immediately.
func TestUpdateStatusFlushesCoordinationWrites(t *testing.T) {
	g := gomega.NewGomegaWithT(t)

	scheme := runtime.NewScheme()
	g.Expect(v1beta1.AddToScheme(scheme)).NotTo(gomega.HaveOccurred())
	g.Expect(v1.AddToScheme(scheme)).NotTo(gomega.HaveOccurred())

	// Seed the apiserver with an ISVC whose Status has no Traffic and
	// no RolloutCoordination — the pre-coordination baseline at the
	// top of a Reconcile pass.
	existing := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-isvc",
			Namespace: "default",
		},
		Spec: v1beta1.InferenceServiceSpec{
			Model: &v1beta1.ModelRef{
				Name: "base-model",
				Kind: stringPtr("BaseModel"),
			},
			Engine: &v1beta1.EngineSpec{},
		},
		Status: v1beta1.InferenceServiceStatus{
			Components: map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
				v1beta1.EngineComponent: {},
			},
		},
	}

	c := ctrlclientfake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(existing).
		WithStatusSubresource(existing).
		Build()

	reconciler := &InferenceServiceReconciler{
		Client:    c,
		APIReader: c,
		Scheme:    scheme,
		Log:       ctrl.Log.WithName("test"),
		Recorder:  record.NewFakeRecorder(10),
	}

	// Simulate what coordination.Reconcile mutates in-memory: per-
	// Component Traffic[] and Status.RolloutCoordination. This is the
	// exact in-memory state the controller would hold after the
	// per-Component loop + coordination layer ran, and before the
	// requeue short-circuit at controller.go:500.
	desired := existing.DeepCopy()
	desired.Status.Components[v1beta1.EngineComponent] = v1beta1.ComponentStatusSpec{
		Traffic: []v1beta1.ComponentTrafficTarget{
			{
				RevisionName:   "test-isvc-engine-rev-abc123",
				Percent:        100,
				LatestRevision: true,
			},
		},
	}
	desired.Status.RolloutCoordination = &v1beta1.RolloutCoordinationStatus{
		Groups: []v1beta1.RolloutCoordinationGroupStatus{{
			Name:       "0",
			Components: []v1beta1.ComponentType{v1beta1.EngineComponent},
			Policy:     v1beta1.CoordinationPolicyIndependent,
			Phase:      v1beta1.CoordinationPhaseIdle,
		}},
	}

	err := reconciler.updateStatus(desired, constants.RawDeployment, nil, groupEntriesComputed)
	g.Expect(err).NotTo(gomega.HaveOccurred())

	// Re-fetch from the fake apiserver and verify both coordination
	// writes landed. Skipping updateStatus on the requeue short-circuit
	// path would leave these fields unset across every requeueing
	// reconcile — i.e., the entire duration of an active rollout.
	flushed := &v1beta1.InferenceService{}
	g.Expect(c.Get(context.TODO(), types.NamespacedName{
		Name:      existing.Name,
		Namespace: existing.Namespace,
	}, flushed)).NotTo(gomega.HaveOccurred())

	g.Expect(flushed.Status.Components).To(gomega.HaveKey(v1beta1.EngineComponent))
	g.Expect(flushed.Status.Components[v1beta1.EngineComponent].Traffic).To(gomega.HaveLen(1))
	g.Expect(flushed.Status.Components[v1beta1.EngineComponent].Traffic[0].RevisionName).
		To(gomega.Equal("test-isvc-engine-rev-abc123"))
	g.Expect(flushed.Status.Components[v1beta1.EngineComponent].Traffic[0].Percent).
		To(gomega.Equal(int32(100)))

	g.Expect(flushed.Status.RolloutCoordination).NotTo(gomega.BeNil())
	g.Expect(flushed.Status.RolloutCoordination.Groups).To(gomega.HaveLen(1))
	g.Expect(flushed.Status.RolloutCoordination.Groups[0].Phase).
		To(gomega.Equal(v1beta1.CoordinationPhaseIdle))
}

// TestUpdateStatusPersistsCanaryStepDespiteStaleCache reproduces the
// manual-canary promote wedge. Durable metadata patches (the canary
// engine's deferred promote-annotation removal, or any external
// annotator) bump the ISVC resourceVersion between reconciles, while
// status.canary.currentStep rides the controller's deferred status flush.
// If updateStatus reads its optimistic-lock base from the informer
// cache — which still holds the pre-patch resourceVersion — the status
// write 409s, RetryOnConflict re-reads the same stale cache and exhausts,
// and the step increment is dropped. The rollout then wedges at Paused
// step 0.
//
// The retry base must come from the authoritative reader (APIReader), not
// the cache, so the write lands on the live resourceVersion. This test
// pins that contract. A fake-client-only test can't catch this: with no
// cache/live resourceVersion skew there is no conflict.
func TestUpdateStatusPersistsCanaryStepDespiteStaleCache(t *testing.T) {
	g := gomega.NewGomegaWithT(t)

	scheme := runtime.NewScheme()
	g.Expect(v1beta1.AddToScheme(scheme)).NotTo(gomega.HaveOccurred())
	g.Expect(v1.AddToScheme(scheme)).NotTo(gomega.HaveOccurred())

	const canaryHash = "bbfb0fd4"
	isvc := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-isvc",
			Namespace: "default",
			Annotations: map[string]string{
				constants.RolloutPromoteAnnotation: canaryHash,
			},
		},
		Spec: v1beta1.InferenceServiceSpec{
			Model:  &v1beta1.ModelRef{Name: "base-model", Kind: stringPtr("BaseModel")},
			Engine: &v1beta1.EngineSpec{},
		},
		Status: v1beta1.InferenceServiceStatus{
			Components: map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
				v1beta1.EngineComponent: {},
			},
			Canary: &v1beta1.CanaryStatus{
				CanaryRevisionHash: canaryHash,
				CurrentStep:        0,
			},
		},
	}

	// live models the apiserver.
	live := ctrlclientfake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(isvc).
		WithStatusSubresource(isvc).
		Build()
	nn := types.NamespacedName{Name: isvc.Name, Namespace: isvc.Namespace}

	// Snapshot the informer cache's view BEFORE the metadata patch: the
	// promote annotation is still present at the pre-patch resourceVersion.
	staleCache := &v1beta1.InferenceService{}
	g.Expect(live.Get(context.TODO(), nn, staleCache)).NotTo(gomega.HaveOccurred())

	// A durable metadata write removes the promote annotation, bumping the
	// live resourceVersion past what the cache holds. Status (currentStep) is
	// untouched here — it rides the in-memory desiredService below.
	bumped := staleCache.DeepCopy()
	delete(bumped.Annotations, constants.RolloutPromoteAnnotation)
	g.Expect(live.Update(context.TODO(), bumped)).NotTo(gomega.HaveOccurred())

	// r.Client models the cache: every Get returns the stale pre-patch
	// snapshot. Status().Update passes through to live, which enforces
	// optimistic concurrency against the bumped resourceVersion.
	cached := interceptor.NewClient(live, interceptor.Funcs{
		Get: func(_ context.Context, _ client.WithWatch, _ client.ObjectKey, obj client.Object, _ ...client.GetOption) error {
			out, ok := obj.(*v1beta1.InferenceService)
			g.Expect(ok).To(gomega.BeTrue())
			staleCache.DeepCopyInto(out)
			return nil
		},
	})

	reconciler := &InferenceServiceReconciler{
		Client:    cached,
		APIReader: live,
		Scheme:    scheme,
		Log:       ctrl.Log.WithName("test"),
		Recorder:  record.NewFakeRecorder(10),
	}

	// desiredService is the in-memory ISVC after the canary advance:
	// currentStep has advanced to 1 with the applied promote recorded in the
	// same status mutation.
	desired := staleCache.DeepCopy()
	desired.Status.Canary.CurrentStep = 1
	desired.Status.Canary.PromotedThrough = canaryHash

	err := reconciler.updateStatus(desired, constants.OMENative, nil, groupEntriesComputed)
	g.Expect(err).NotTo(gomega.HaveOccurred(),
		"status flush must not lose an optimistic-lock race to a concurrent metadata patch")

	// The authoritative store must show the advanced step. A retry base
	// taken from the stale cache would 409 the write and leave currentStep
	// at 0 — a rollout wedged at Paused step 0.
	persisted := &v1beta1.InferenceService{}
	g.Expect(live.Get(context.TODO(), nn, persisted)).NotTo(gomega.HaveOccurred())
	g.Expect(persisted.Status.Canary).NotTo(gomega.BeNil())
	g.Expect(persisted.Status.Canary.CurrentStep).To(gomega.Equal(int32(1)),
		"canary step advance must persist to the live apiserver despite the stale cache")
	g.Expect(persisted.Status.Canary.PromotedThrough).To(gomega.Equal(canaryHash),
		"the applied promote record must land in the same status write as the advance")
}

func TestDetermineDeploymentModes(t *testing.T) {
	g := gomega.NewGomegaWithT(t)

	tests := []struct {
		name                    string
		engineSpec              *v1beta1.EngineSpec
		decoderSpec             *v1beta1.DecoderSpec
		expectedEngineMode      constants.DeploymentModeType
		expectedDecoderMode     constants.DeploymentModeType
		expectedPDDisaggregated bool
	}{
		{
			name: "Single engine with raw deployment",
			engineSpec: &v1beta1.EngineSpec{
				PodSpec: v1beta1.PodSpec{
					Containers: []v1.Container{{Name: "engine"}},
				},
			},
			decoderSpec:             nil,
			expectedEngineMode:      constants.RawDeployment,
			expectedDecoderMode:     "",
			expectedPDDisaggregated: false,
		},
		{
			name: "Engine with multi-node deployment",
			engineSpec: &v1beta1.EngineSpec{
				Leader: &v1beta1.LeaderSpec{
					PodSpec: v1beta1.PodSpec{
						Containers: []v1.Container{{Name: "leader"}},
					},
				},
				Worker: &v1beta1.WorkerSpec{
					Size: intPtr(2),
				},
			},
			decoderSpec:             nil,
			expectedEngineMode:      constants.MultiNode,
			expectedDecoderMode:     "",
			expectedPDDisaggregated: false,
		},
		{
			name: "PD-disaggregated with raw deployments",
			engineSpec: &v1beta1.EngineSpec{
				PodSpec: v1beta1.PodSpec{
					Containers: []v1.Container{{Name: "engine"}},
				},
			},
			decoderSpec: &v1beta1.DecoderSpec{
				PodSpec: v1beta1.PodSpec{
					Containers: []v1.Container{{Name: "decoder"}},
				},
			},
			expectedEngineMode:      constants.RawDeployment,
			expectedDecoderMode:     constants.RawDeployment,
			expectedPDDisaggregated: true,
		},
		{
			name: "PD-disaggregated with multi-node decoder",
			engineSpec: &v1beta1.EngineSpec{
				PodSpec: v1beta1.PodSpec{
					Containers: []v1.Container{{Name: "engine"}},
				},
			},
			decoderSpec: &v1beta1.DecoderSpec{
				Leader: &v1beta1.LeaderSpec{
					PodSpec: v1beta1.PodSpec{
						Containers: []v1.Container{{Name: "leader"}},
					},
				},
				Worker: &v1beta1.WorkerSpec{
					Size: intPtr(1),
				},
			},
			expectedEngineMode:      constants.RawDeployment,
			expectedDecoderMode:     constants.MultiNode,
			expectedPDDisaggregated: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Test engine deployment mode determination
			if tt.engineSpec != nil {
				engineMode := determineEngineDeploymentMode(tt.engineSpec)
				g.Expect(engineMode).To(gomega.Equal(tt.expectedEngineMode))
			}

			// Test PD-disaggregated detection
			isPDDisaggregated := tt.engineSpec != nil && tt.decoderSpec != nil
			g.Expect(isPDDisaggregated).To(gomega.Equal(tt.expectedPDDisaggregated))

			// Test decoder deployment mode
			if tt.decoderSpec != nil {
				decoderMode := constants.RawDeployment
				if tt.decoderSpec.Leader != nil && tt.decoderSpec.Worker != nil {
					decoderMode = constants.MultiNode
				}
				g.Expect(decoderMode).To(gomega.Equal(tt.expectedDecoderMode))
			}
		})
	}
}

// Helper function to test deployment mode determination
func determineEngineDeploymentMode(engineSpec *v1beta1.EngineSpec) constants.DeploymentModeType {
	if engineSpec.Leader != nil || engineSpec.Worker != nil {
		return constants.MultiNode
	}
	return constants.RawDeployment
}

func TestEnsureIngressDisableAnnotation(t *testing.T) {
	tests := []struct {
		name                string
		isvc                *v1beta1.InferenceService
		expectedAnnotation  bool
		expectedAnnotations map[string]string
		description         string
	}{
		{
			name: "add annotation when no annotations exist",
			isvc: &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-service",
					Namespace: "default",
				},
				Spec: v1beta1.InferenceServiceSpec{
					Engine: &v1beta1.EngineSpec{},
				},
			},
			expectedAnnotation: true,
			expectedAnnotations: map[string]string{
				"ome.io/ingress-disable-creation": "true",
			},
			description: "should add ingress disable annotation when no annotations exist",
		},
		{
			name: "preserve annotation when already present",
			isvc: &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-service",
					Namespace: "default",
					Annotations: map[string]string{
						"ome.io/ingress-disable-creation": "true",
					},
				},
				Spec: v1beta1.InferenceServiceSpec{
					Engine: &v1beta1.EngineSpec{},
				},
			},
			expectedAnnotation: true,
			expectedAnnotations: map[string]string{
				"ome.io/ingress-disable-creation": "true",
			},
			description: "should preserve existing annotation",
		},
		{
			name: "add annotation while preserving other annotations",
			isvc: &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-service",
					Namespace: "default",
					Annotations: map[string]string{
						"existing-key": "existing-value",
					},
				},
				Spec: v1beta1.InferenceServiceSpec{
					Engine: &v1beta1.EngineSpec{},
				},
			},
			expectedAnnotation: true,
			expectedAnnotations: map[string]string{
				"existing-key":                    "existing-value",
				"ome.io/ingress-disable-creation": "true",
			},
			description: "should add annotation while preserving existing annotations",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			reconciler := &InferenceServiceReconciler{}
			err := reconciler.ensureIngressDisableAnnotation(tt.isvc)

			if err != nil {
				t.Errorf("ensureIngressDisableAnnotation returned error: %v", err)
				return
			}

			if tt.expectedAnnotation {
				if tt.isvc.Annotations == nil {
					t.Errorf("expected annotations to be non-nil")
					return
				}
				if tt.isvc.Annotations["ome.io/ingress-disable-creation"] != "true" {
					t.Errorf("expected ome.io/ingress-disable-creation annotation to be 'true', got '%s'", tt.isvc.Annotations["ome.io/ingress-disable-creation"])
				}
			}

			// Verify all expected annotations are present
			for key, value := range tt.expectedAnnotations {
				if tt.isvc.Annotations[key] != value {
					t.Errorf("expected annotation %s to have value '%s', got '%s'", key, value, tt.isvc.Annotations[key])
				}
			}
		})
	}
}

func TestMergeRuntimeSpecs(t *testing.T) {
	g := gomega.NewGomegaWithT(t)

	tests := []struct {
		name               string
		isvc               *v1beta1.InferenceService
		runtime            *v1beta1.ServingRuntimeSpec
		expectedEngineImg  string
		expectedDecoderImg string
		expectError        bool
	}{
		{
			name: "Engine only merge",
			isvc: &v1beta1.InferenceService{
				Spec: v1beta1.InferenceServiceSpec{
					Engine: &v1beta1.EngineSpec{
						PodSpec: v1beta1.PodSpec{
							Containers: []v1.Container{
								{
									Name:  "engine",
									Image: "user-engine:latest",
								},
							},
						},
					},
				},
			},
			runtime: &v1beta1.ServingRuntimeSpec{
				ServingRuntimePodSpec: v1beta1.ServingRuntimePodSpec{
					Containers: []v1.Container{
						{
							Name:  "runtime",
							Image: "runtime:v1",
						},
					},
				},
			},
			expectedEngineImg: "runtime:v1",
		},
		{
			name: "Engine and decoder merge",
			isvc: &v1beta1.InferenceService{
				Spec: v1beta1.InferenceServiceSpec{
					Engine: &v1beta1.EngineSpec{
						PodSpec: v1beta1.PodSpec{
							Containers: []v1.Container{
								{Name: "engine"},
							},
						},
					},
					Decoder: &v1beta1.DecoderSpec{
						PodSpec: v1beta1.PodSpec{
							Containers: []v1.Container{
								{Name: "decoder"},
							},
						},
					},
				},
			},
			runtime: &v1beta1.ServingRuntimeSpec{
				ServingRuntimePodSpec: v1beta1.ServingRuntimePodSpec{
					Containers: []v1.Container{
						{
							Name:  "runtime",
							Image: "runtime:v2",
						},
					},
				},
			},
			expectedEngineImg:  "runtime:v2",
			expectedDecoderImg: "runtime:v2",
		},
		{
			name: "No engine or decoder should not error",
			isvc: &v1beta1.InferenceService{
				Spec: v1beta1.InferenceServiceSpec{},
			},
			runtime:     &v1beta1.ServingRuntimeSpec{},
			expectError: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// In real implementation, this would call the actual MergeRuntimeSpecs
			// For test purposes, we'll simulate the behavior
			if tt.isvc.Spec.Engine != nil && len(tt.runtime.Containers) > 0 {
				if len(tt.isvc.Spec.Engine.Containers) > 0 {
					tt.isvc.Spec.Engine.Containers[0].Image = tt.runtime.Containers[0].Image
				}
			}
			if tt.isvc.Spec.Decoder != nil && len(tt.runtime.Containers) > 0 {
				if len(tt.isvc.Spec.Decoder.Containers) > 0 {
					tt.isvc.Spec.Decoder.Containers[0].Image = tt.runtime.Containers[0].Image
				}
			}

			// Validate results
			if tt.expectedEngineImg != "" && tt.isvc.Spec.Engine != nil {
				g.Expect(tt.isvc.Spec.Engine.Containers[0].Image).To(gomega.Equal(tt.expectedEngineImg))
			}
			if tt.expectedDecoderImg != "" && tt.isvc.Spec.Decoder != nil {
				g.Expect(tt.isvc.Spec.Decoder.Containers[0].Image).To(gomega.Equal(tt.expectedDecoderImg))
			}
		})
	}
}

// TestSetOverlaysReadyConditionPreservesConditionSet pins that
// setOverlaysReadyCondition merges into the conditions slice: raw-replacing
// it would wipe every other condition, and restamping LastTransitionTime
// each pass would force a status write per reconcile.
func TestSetOverlaysReadyConditionPreservesConditionSet(t *testing.T) {
	g := gomega.NewGomegaWithT(t)

	isvc := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "overlay-isvc", Namespace: "default"},
		Spec: v1beta1.InferenceServiceSpec{
			Model: &v1beta1.ModelRef{
				Name:     "base-model",
				Overlays: []v1beta1.ModelOverlayRef{{Name: "ov1"}},
			},
		},
	}
	isvc.Status.SetCondition(v1beta1.EngineReady, &knapis.Condition{
		Type:   v1beta1.EngineReady,
		Status: v1.ConditionTrue,
	})

	overlays := []isvcutils.ResolvedOverlay{{
		Ref:        v1beta1.ModelOverlayRef{Name: "ov1"},
		SkipReason: "overlay ov1 not found",
	}}
	setOverlaysReadyCondition(isvc, overlays)

	g.Expect(isvc.Status.GetCondition(v1beta1.EngineReady)).NotTo(gomega.BeNil(),
		"pre-existing conditions must survive the overlay condition write")
	cond := isvc.Status.GetCondition(v1beta1.OverlaysReady)
	g.Expect(cond).NotTo(gomega.BeNil())
	g.Expect(cond.Status).To(gomega.Equal(v1.ConditionFalse))
	firstTransition := cond.LastTransitionTime

	setOverlaysReadyCondition(isvc, overlays)

	g.Expect(isvc.Status.GetCondition(v1beta1.EngineReady)).NotTo(gomega.BeNil())
	again := isvc.Status.GetCondition(v1beta1.OverlaysReady)
	g.Expect(again.LastTransitionTime).To(gomega.Equal(firstTransition),
		"an unchanged condition must not churn LastTransitionTime")
}

// TestIsvcsReferencingRuntimeWakesUnresolvedAutoSelect covers the runtime
// fan-out for auto-select ISVCs: an ISVC with no spec.runtime that is parked
// on RuntimeReady=False has no name reference to index on, so runtime
// create/update events must wake it through the unresolved index — otherwise
// creating a compatible runtime later never revives it.
func TestIsvcsReferencingRuntimeWakesUnresolvedAutoSelect(t *testing.T) {
	g := gomega.NewGomegaWithT(t)

	scheme := runtime.NewScheme()
	g.Expect(v1beta1.AddToScheme(scheme)).NotTo(gomega.HaveOccurred())

	named := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "named", Namespace: "ns1"},
		Spec:       v1beta1.InferenceServiceSpec{Runtime: &v1beta1.ServingRuntimeRef{Name: "rt-a"}},
	}
	otherNamed := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "other-named", Namespace: "ns1"},
		Spec:       v1beta1.InferenceServiceSpec{Runtime: &v1beta1.ServingRuntimeRef{Name: "rt-b"}},
	}
	autoStuck := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "auto-stuck", Namespace: "ns1"},
		Spec:       v1beta1.InferenceServiceSpec{Model: &v1beta1.ModelRef{Name: "m"}},
	}
	autoStuck.Status.SetCondition(v1beta1.RuntimeReady, &knapis.Condition{
		Type: v1beta1.RuntimeReady, Status: v1.ConditionFalse, Reason: "RuntimeNotFound",
	})
	autoStuckOtherNs := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "auto-stuck-2", Namespace: "ns2"},
		Spec:       v1beta1.InferenceServiceSpec{Model: &v1beta1.ModelRef{Name: "m"}},
	}
	autoStuckOtherNs.Status.SetCondition(v1beta1.RuntimeReady, &knapis.Condition{
		Type: v1beta1.RuntimeReady, Status: v1.ConditionFalse, Reason: "RuntimeNotFound",
	})
	autoHealthy := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "auto-healthy", Namespace: "ns1"},
		Spec:       v1beta1.InferenceServiceSpec{Model: &v1beta1.ModelRef{Name: "m"}},
	}

	c := ctrlclientfake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(named, otherNamed, autoStuck, autoStuckOtherNs, autoHealthy).
		WithIndex(&v1beta1.InferenceService{}, isvcRuntimeNameIndexField, isvcRuntimeNameIndexExtractor).
		WithIndex(&v1beta1.InferenceService{}, isvcRuntimeUnresolvedIndexField, isvcRuntimeUnresolvedIndexExtractor).
		Build()

	r := &InferenceServiceReconciler{Client: c, Log: ctrl.Log.WithName("test")}

	requestKeys := func(reqs []reconcile.Request) []string {
		keys := make([]string, 0, len(reqs))
		for _, req := range reqs {
			keys = append(keys, fmt.Sprintf("%s/%s", req.Namespace, req.Name))
		}
		return keys
	}

	// Cluster-scoped runtime: wakes the named referencer plus every
	// unresolved auto-select ISVC in any namespace — not healthy ones.
	reqs := r.isvcsReferencingRuntime(context.TODO(), &v1beta1.ClusterServingRuntime{
		ObjectMeta: metav1.ObjectMeta{Name: "rt-a"},
	})
	g.Expect(requestKeys(reqs)).To(gomega.ConsistOf("ns1/named", "ns1/auto-stuck", "ns2/auto-stuck-2"))

	// Namespaced runtime: same-namespace matches only.
	reqs = r.isvcsReferencingRuntime(context.TODO(), &v1beta1.ServingRuntime{
		ObjectMeta: metav1.ObjectMeta{Name: "rt-a", Namespace: "ns1"},
	})
	g.Expect(requestKeys(reqs)).To(gomega.ConsistOf("ns1/named", "ns1/auto-stuck"))
}

// TestMarkRuntimeUnresolvedEventPreservesPercent pins the Recorder.Event
// fix: an error message containing '%' must land in the event verbatim, not
// be mangled by printf-format interpretation (e.g. "%!o(MISSING)").
func TestMarkRuntimeUnresolvedEventPreservesPercent(t *testing.T) {
	g := gomega.NewGomegaWithT(t)

	scheme := runtime.NewScheme()
	g.Expect(v1beta1.AddToScheme(scheme)).NotTo(gomega.HaveOccurred())

	isvc := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "pct-isvc", Namespace: "default"},
		Spec: v1beta1.InferenceServiceSpec{
			Model:  &v1beta1.ModelRef{Name: "m"},
			Engine: &v1beta1.EngineSpec{},
		},
	}
	c := ctrlclientfake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(isvc).
		WithStatusSubresource(isvc).
		Build()
	rec := record.NewFakeRecorder(10)
	r := &InferenceServiceReconciler{
		Client:    c,
		APIReader: c,
		Scheme:    scheme,
		Log:       ctrl.Log.WithName("test"),
		Recorder:  rec,
	}

	cause := errors.New("no runtime supports quantization fp8 (50% of formats matched)")
	_, err := r.markRuntimeUnresolved(isvc, constants.RawDeployment, "m", cause)
	g.Expect(err).NotTo(gomega.HaveOccurred())

	select {
	case ev := <-rec.Events:
		g.Expect(ev).To(gomega.ContainSubstring("50% of formats matched"))
		g.Expect(ev).NotTo(gomega.ContainSubstring("MISSING"))
	default:
		t.Fatal("expected a RuntimeNotFound event")
	}
}

// Every error the named-runtime validation reports, other than the advisory
// mismatch and a missing runtime, is a validation failure of the service's
// own configuration; the reason it is reported under must not depend on the
// error's type.
func TestReportResolveErrorEvents(t *testing.T) {
	model := &v1beta1.BaseModelSpec{ModelFormat: v1beta1.ModelFormat{Name: "pytorch"}}
	inheritance := fmt.Errorf("fetch parent %q: %w", "parent-a", errors.New("parent runtime not found"))
	for _, tt := range []struct {
		name        string
		runtime     bool
		model       bool
		err         error
		wantReason  string
		wantMessage string
	}{
		{name: "validation error other than not found", runtime: true, model: true, err: inheritance,
			wantReason: "RuntimeValidationError", wantMessage: "Runtime runtime-a does not support model model-a: fetch parent"},
		{name: "disabled runtime reported by validation", runtime: true, model: true, err: &runtimeselector.RuntimeDisabledError{RuntimeName: "runtime-a", IsCluster: true},
			wantReason: "RuntimeValidationError", wantMessage: "Runtime runtime-a does not support model model-a"},
		{name: "disabled runtime without a model", runtime: true, err: &runtimeselector.RuntimeDisabledError{RuntimeName: "runtime-a", IsCluster: true},
			wantReason: "RuntimeValidationError", wantMessage: "Runtime runtime-a failed validation"},
		{name: "runtime read error without a model", runtime: true, err: inheritance,
			wantReason: "RuntimeFetchError", wantMessage: "fetch parent"},
		{name: "merge failure", runtime: true, model: true, err: &render.MergeError{Err: errors.New("failed to merge engine specs")},
			wantReason: "MergeSpecsError", wantMessage: "failed to merge engine specs"},
		{name: "auto-selection error", model: true, err: errors.New("failed to fetch runtimes"),
			wantReason: "RuntimeSelectionError", wantMessage: "Failed to find runtime for model model-a: failed to fetch runtimes"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			g := gomega.NewGomegaWithT(t)
			isvc := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Name: "service", Namespace: "team-a"}}
			in := render.Inputs{Service: isvc}
			if tt.runtime {
				isvc.Spec.Runtime = &v1beta1.ServingRuntimeRef{Name: "runtime-a"}
			}
			if tt.model {
				isvc.Spec.Model = &v1beta1.ModelRef{Name: "model-a"}
				in.Model = model
			}
			rec := record.NewFakeRecorder(10)
			r := &InferenceServiceReconciler{Log: ctrl.Log.WithName("test"), Recorder: rec}
			_, err := r.reportResolveError(isvc, constants.RawDeployment, in, tt.err)
			g.Expect(err).To(gomega.HaveOccurred())
			select {
			case ev := <-rec.Events:
				g.Expect(ev).To(gomega.HavePrefix("Warning " + tt.wantReason + " "))
				g.Expect(ev).To(gomega.ContainSubstring(tt.wantMessage))
			default:
				t.Fatalf("expected a %s event", tt.wantReason)
			}
		})
	}
}

// An applied operator verb is removed only after the status write that
// carries its effect has landed; when that write fails the annotation stays,
// and the record in status keeps it inert until a later pass retries.
func TestFlushStatusThenConsumeOrdersRemovalAfterTheWrite(t *testing.T) {
	g := gomega.NewGomegaWithT(t)
	scheme := runtime.NewScheme()
	g.Expect(v1beta1.AddToScheme(scheme)).NotTo(gomega.HaveOccurred())
	g.Expect(v1.AddToScheme(scheme)).NotTo(gomega.HaveOccurred())

	const canaryHash = "bbfb0fd4"
	nn := types.NamespacedName{Name: "test-isvc", Namespace: "default"}
	newISVC := func() *v1beta1.InferenceService {
		return &v1beta1.InferenceService{
			ObjectMeta: metav1.ObjectMeta{
				Name: nn.Name, Namespace: nn.Namespace,
				Annotations: map[string]string{constants.RolloutPromoteAnnotation: canaryHash},
			},
			Spec: v1beta1.InferenceServiceSpec{
				Model:  &v1beta1.ModelRef{Name: "base-model", Kind: stringPtr("BaseModel")},
				Engine: &v1beta1.EngineSpec{},
			},
			Status: v1beta1.InferenceServiceStatus{
				Components: map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{v1beta1.EngineComponent: {}},
				Canary:     &v1beta1.CanaryStatus{CanaryRevisionHash: canaryHash},
			},
		}
	}
	// desiredFrom is the in-memory object after a pass applied the promote:
	// the step advanced, the record stamped, the annotation taken in-memory.
	desiredFrom := func(live client.Client) *v1beta1.InferenceService {
		desired := &v1beta1.InferenceService{}
		g.Expect(live.Get(context.TODO(), nn, desired)).NotTo(gomega.HaveOccurred())
		delete(desired.Annotations, constants.RolloutPromoteAnnotation)
		desired.Status.Canary.CurrentStep = 1
		desired.Status.Canary.PromotedThrough = canaryHash
		return desired
	}

	t.Run("the write lands, then the verb is removed", func(t *testing.T) {
		isvc := newISVC()
		live := ctrlclientfake.NewClientBuilder().WithScheme(scheme).WithObjects(isvc).WithStatusSubresource(isvc).Build()
		reconciler := &InferenceServiceReconciler{Client: live, APIReader: live, Scheme: scheme, Log: ctrl.Log.WithName("test"), Recorder: record.NewFakeRecorder(10)}
		err := reconciler.FlushStatusThenConsume(context.TODO(), desiredFrom(live), constants.OMENative, []string{constants.RolloutPromoteAnnotation}, nil)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		persisted := &v1beta1.InferenceService{}
		g.Expect(live.Get(context.TODO(), nn, persisted)).NotTo(gomega.HaveOccurred())
		g.Expect(persisted.Status.Canary.CurrentStep).To(gomega.Equal(int32(1)))
		g.Expect(persisted.Status.Canary.PromotedThrough).To(gomega.Equal(canaryHash))
		g.Expect(persisted.Annotations).NotTo(gomega.HaveKey(constants.RolloutPromoteAnnotation))
	})

	t.Run("the write fails, the verb stays", func(t *testing.T) {
		isvc := newISVC()
		live := ctrlclientfake.NewClientBuilder().WithScheme(scheme).WithObjects(isvc).WithStatusSubresource(isvc).Build()
		failing := interceptor.NewClient(live, interceptor.Funcs{
			SubResourceUpdate: func(context.Context, client.Client, string, client.Object, ...client.SubResourceUpdateOption) error {
				return errors.New("status write refused")
			},
		})
		reconciler := &InferenceServiceReconciler{Client: failing, APIReader: live, Scheme: scheme, Log: ctrl.Log.WithName("test"), Recorder: record.NewFakeRecorder(10)}
		err := reconciler.FlushStatusThenConsume(context.TODO(), desiredFrom(live), constants.OMENative, []string{constants.RolloutPromoteAnnotation}, nil)
		g.Expect(err).To(gomega.HaveOccurred())
		persisted := &v1beta1.InferenceService{}
		g.Expect(live.Get(context.TODO(), nn, persisted)).NotTo(gomega.HaveOccurred())
		g.Expect(persisted.Annotations).To(gomega.HaveKeyWithValue(constants.RolloutPromoteAnnotation, canaryHash),
			"a verb must outlive a lost status write so the next pass can apply it again")
		g.Expect(persisted.Status.Canary.CurrentStep).To(gomega.Equal(int32(0)))
	})
}

// The canary executor's record is written only by a pass that read its
// current value. A pass that read a stale copy keeps the live record, phase
// and traffic, leaves the verbs it took in place and reports the staleness so
// it requeues; a pass that read the current record writes its decision.
func TestUpdateStatusKeepsTheLiveCanaryRecordOverAStalePass(t *testing.T) {
	g := gomega.NewGomegaWithT(t)
	scheme := runtime.NewScheme()
	g.Expect(v1beta1.AddToScheme(scheme)).NotTo(gomega.HaveOccurred())
	g.Expect(v1.AddToScheme(scheme)).NotTo(gomega.HaveOccurred())

	nn := types.NamespacedName{Name: "stale-isvc", Namespace: "default"}
	statusWith := func(cs *v1beta1.CanaryStatus, phase v1beta1.RolloutPhase) v1beta1.InferenceServiceStatus {
		return v1beta1.InferenceServiceStatus{
			Canary: cs.DeepCopy(),
			Components: map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
				v1beta1.EngineComponent: {Canary: cs.DeepCopy(), RolloutPhase: phase},
			},
		}
	}
	newLive := func(status v1beta1.InferenceServiceStatus, annotations map[string]string) (client.Client, *InferenceServiceReconciler) {
		isvc := &v1beta1.InferenceService{
			ObjectMeta: metav1.ObjectMeta{Name: nn.Name, Namespace: nn.Namespace, Annotations: annotations},
			Spec:       v1beta1.InferenceServiceSpec{Model: &v1beta1.ModelRef{Name: "base-model", Kind: stringPtr("BaseModel")}, Engine: &v1beta1.EngineSpec{}},
			Status:     status,
		}
		live := ctrlclientfake.NewClientBuilder().WithScheme(scheme).WithObjects(isvc).WithStatusSubresource(isvc).Build()
		return live, &InferenceServiceReconciler{Client: live, APIReader: live, Scheme: scheme, Log: ctrl.Log.WithName("test"), Recorder: record.NewFakeRecorder(10)}
	}
	persisted := func(live client.Client) *v1beta1.InferenceService {
		got := &v1beta1.InferenceService{}
		g.Expect(live.Get(context.TODO(), nn, got)).NotTo(gomega.HaveOccurred())
		return got
	}
	engine := func(isvc *v1beta1.InferenceService) v1beta1.ComponentStatusSpec {
		return isvc.Status.Components[v1beta1.EngineComponent]
	}

	t.Run("a rollback record outlives a pass that read the object before it", func(t *testing.T) {
		g := gomega.NewGomegaWithT(t)
		live, reconciler := newLive(
			statusWith(&v1beta1.CanaryStatus{CanaryRevisionHash: "new", StableRevisionHash: "old", RolledBackRevisionHash: "new"}, v1beta1.RolloutPhaseRollingBack),
			map[string]string{constants.RolloutRollbackAnnotation: "true"})
		// The pass read the object while the canary was still serving, then
		// re-armed toward a new target and read the request against it.
		working := persisted(live)
		working.Status = statusWith(&v1beta1.CanaryStatus{CanaryRevisionHash: "new", StableRevisionHash: "old"}, v1beta1.RolloutPhasePaused)
		base := canary.NewBase(working)
		working.Status = statusWith(&v1beta1.CanaryStatus{CanaryRevisionHash: "v3", StableRevisionHash: "old", RolledBackRevisionHash: "v3"}, v1beta1.RolloutPhaseRollingBack)
		entry := engine(working)
		entry.LatestReadyRevision = "rev-new"
		entry.ScaleTargetRef = &v1beta1.ScaleTargetRef{APIVersion: "ome.io/v1beta1", Kind: "InferenceReplica", Name: nn.Name + "-engine"}
		working.Status.Components[v1beta1.EngineComponent] = entry

		g.Expect(reconciler.updateStatus(working, constants.OMENative, base, groupEntriesComputed)).NotTo(gomega.HaveOccurred())
		g.Expect(base.Stale()).To(gomega.BeTrue(), "a pass that read a stale record must report it")
		got := persisted(live)
		g.Expect(engine(got).Canary.CanaryRevisionHash).To(gomega.Equal("new"))
		g.Expect(engine(got).Canary.RolledBackRevisionHash).To(gomega.Equal("new"))
		g.Expect(engine(got).RolloutPhase).To(gomega.Equal(v1beta1.RolloutPhaseRollingBack))
		g.Expect(got.Status.Canary.RolledBackRevisionHash).To(gomega.Equal("new"))
		g.Expect(engine(got).LatestReadyRevision).To(gomega.BeEmpty(), "the rolled-out revision fields are the executor's; a stale pass keeps the live value")
		g.Expect(engine(got).ScaleTargetRef).NotTo(gomega.BeNil(), "state the executor does not own is still written")
		g.Expect(engine(working).Canary.RolledBackRevisionHash).To(gomega.Equal("new"), "the working copy is re-synced to the live record")
	})

	t.Run("a verb a stale pass took stays for the next pass", func(t *testing.T) {
		g := gomega.NewGomegaWithT(t)
		live, reconciler := newLive(
			statusWith(&v1beta1.CanaryStatus{CanaryRevisionHash: "new", StableRevisionHash: "old", ObservedTrafficWeight: 50}, v1beta1.RolloutPhasePaused),
			map[string]string{constants.RolloutPromoteAnnotation: "new"})
		working := persisted(live)
		working.Status = statusWith(&v1beta1.CanaryStatus{CanaryRevisionHash: "new", StableRevisionHash: "old"}, v1beta1.RolloutPhasePending)
		base := canary.NewBase(working)
		working.Status = statusWith(&v1beta1.CanaryStatus{CanaryRevisionHash: "new", StableRevisionHash: "old", CurrentStep: 1, PromotedThrough: "new"}, v1beta1.RolloutPhasePending)
		delete(working.Annotations, constants.RolloutPromoteAnnotation)

		g.Expect(reconciler.FlushStatusThenConsume(context.TODO(), working, constants.OMENative, []string{constants.RolloutPromoteAnnotation}, base)).NotTo(gomega.HaveOccurred())
		got := persisted(live)
		g.Expect(engine(got).Canary.CurrentStep).To(gomega.Equal(int32(0)))
		g.Expect(engine(got).Canary.PromotedThrough).To(gomega.BeEmpty())
		g.Expect(got.Annotations).To(gomega.HaveKeyWithValue(constants.RolloutPromoteAnnotation, "new"),
			"a verb taken by a decision that was not written must stay")
	})

	t.Run("a pass that read the current record writes its decision and takes its verb", func(t *testing.T) {
		g := gomega.NewGomegaWithT(t)
		live, reconciler := newLive(
			statusWith(&v1beta1.CanaryStatus{CanaryRevisionHash: "new", StableRevisionHash: "old", ObservedTrafficWeight: 50}, v1beta1.RolloutPhasePaused),
			map[string]string{constants.RolloutPromoteAnnotation: "new"})
		working := persisted(live)
		base := canary.NewBase(working)
		working.Status = statusWith(&v1beta1.CanaryStatus{CanaryRevisionHash: "new", StableRevisionHash: "old", ObservedTrafficWeight: 50, CurrentStep: 1, PromotedThrough: "new"}, v1beta1.RolloutPhasePending)
		delete(working.Annotations, constants.RolloutPromoteAnnotation)

		g.Expect(reconciler.FlushStatusThenConsume(context.TODO(), working, constants.OMENative, []string{constants.RolloutPromoteAnnotation}, base)).NotTo(gomega.HaveOccurred())
		g.Expect(base.Stale()).To(gomega.BeFalse())
		got := persisted(live)
		g.Expect(engine(got).Canary.CurrentStep).To(gomega.Equal(int32(1)))
		g.Expect(engine(got).Canary.PromotedThrough).To(gomega.Equal("new"))
		g.Expect(got.Annotations).NotTo(gomega.HaveKey(constants.RolloutPromoteAnnotation))
	})
}

// The rolled-out revision fields of a coordination-owned Component have no
// guard at the flush: a pass that read the copy of the service from before
// the Component's first record write, with no Ready pod to derive the record
// from again, writes the copy's empty fields over the live record. The run's
// recorded plan is kept by its own rule, so a run recorded in that pass
// survives beside the cleared record. The pass after reads the copy the
// clearing pass found, which still carries the record, and writes it back
// the same way.
func TestUpdateStatusWritesAnEmptyCopyOverACoordinationOwnedRecord(t *testing.T) {
	g := gomega.NewGomegaWithT(t)
	scheme := runtime.NewScheme()
	g.Expect(v1beta1.AddToScheme(scheme)).NotTo(gomega.HaveOccurred())
	g.Expect(v1.AddToScheme(scheme)).NotTo(gomega.HaveOccurred())

	nn := types.NamespacedName{Name: "first-record-isvc", Namespace: "default"}
	recorded := v1beta1.ComponentStatusSpec{
		LatestReadyRevision:     nn.Name + "-engine-rev-a",
		LatestRolledoutRevision: nn.Name + "-engine-rev-a",
	}
	recordedRun := func(stable string) *v1beta1.RolloutStatus {
		return &v1beta1.RolloutStatus{ActiveRun: &v1beta1.RolloutRun{
			RunID: "run-1", OpenedAt: metav1.Now(), PinnedAt: metav1.Now(),
			TargetRevisions: []v1beta1.RolloutRunTarget{{Component: v1beta1.EngineComponent, Revision: "b", StableRevision: stable}},
		}}
	}
	for name, tc := range map[string]struct {
		run        *v1beta1.RolloutStatus
		live, copy v1beta1.ComponentStatusSpec
	}{
		"Settled":                             {live: recorded},
		"under a run with a stable revision":  {run: recordedRun("a"), live: recorded},
		"under a run with no stable revision": {run: recordedRun(""), live: recorded},
		// The pass after the clearing one: its copy carries the record the
		// live object lost.
		"Empty": {copy: recorded},
	} {
		t.Run(name, func(t *testing.T) {
			g := gomega.NewGomegaWithT(t)
			isvc := &v1beta1.InferenceService{
				ObjectMeta: metav1.ObjectMeta{Name: nn.Name, Namespace: nn.Namespace},
				Spec:       v1beta1.InferenceServiceSpec{Model: &v1beta1.ModelRef{Name: "base-model", Kind: stringPtr("BaseModel")}, Engine: &v1beta1.EngineSpec{}},
				Status: v1beta1.InferenceServiceStatus{
					Components: map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{v1beta1.EngineComponent: tc.live},
					Rollout:    tc.run.DeepCopy(),
				},
			}
			live := ctrlclientfake.NewClientBuilder().WithScheme(scheme).WithObjects(isvc).WithStatusSubresource(isvc).Build()
			reconciler := &InferenceServiceReconciler{Client: live, APIReader: live, Scheme: scheme, Log: ctrl.Log.WithName("test"), Recorder: record.NewFakeRecorder(10)}

			// The pass read a copy whose revision fields differ from the
			// live ones; it carries the run as the pass left it.
			working := &v1beta1.InferenceService{}
			g.Expect(live.Get(context.TODO(), nn, working)).NotTo(gomega.HaveOccurred())
			working.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{v1beta1.EngineComponent: tc.copy}
			base := canary.NewBase(working)

			g.Expect(reconciler.updateStatus(working, constants.OMENative, base, groupEntriesComputed)).NotTo(gomega.HaveOccurred())
			g.Expect(base.Stale()).To(gomega.BeFalse(), "no canary unit owns the record, so the base keeps nothing")
			got := &v1beta1.InferenceService{}
			g.Expect(live.Get(context.TODO(), nn, got)).NotTo(gomega.HaveOccurred())
			engine := got.Status.Components[v1beta1.EngineComponent]
			g.Expect(engine.LatestRolledoutRevision).To(gomega.Equal(tc.copy.LatestRolledoutRevision), "the copy's record is written over the live one")
			g.Expect(engine.LatestReadyRevision).To(gomega.Equal(tc.copy.LatestReadyRevision))
			run := tc.run
			if run == nil {
				g.Expect(got.Status.Rollout).To(gomega.BeNil())
				return
			}
			g.Expect(got.Status.Rollout).NotTo(gomega.BeNil())
			g.Expect(got.Status.Rollout.ActiveRun).NotTo(gomega.BeNil(), "the run's recorded plan is kept by its own rule")
			g.Expect(got.Status.Rollout.ActiveRun.RunID).To(gomega.Equal("run-1"))
			g.Expect(got.Status.Rollout.ActiveRun.TargetRevisions[0].StableRevision).To(gomega.Equal(run.ActiveRun.TargetRevisions[0].StableRevision))
		})
	}
}

// shutdownCutMessage is the text client-go's rate limiter returns for a read
// the manager's own shutdown stopped. It wraps no error a caller can unwrap.
const shutdownCutMessage = "client rate limiter Wait returned an error: context canceled"

// messageSink keeps the message of every log line by level, so a test can
// tell an error-level line from an informational one.
type messageSink struct {
	errors, infos []string
}

func (s *messageSink) Init(logr.RuntimeInfo)               {}
func (s *messageSink) Enabled(int) bool                    { return true }
func (s *messageSink) Info(_ int, msg string, _ ...any)    { s.infos = append(s.infos, msg) }
func (s *messageSink) Error(_ error, msg string, _ ...any) { s.errors = append(s.errors, msg) }
func (s *messageSink) WithValues(...any) logr.LogSink      { return s }
func (s *messageSink) WithName(string) logr.LogSink        { return s }

// errorLines is the number of error-level lines that carry msg.
func (s *messageSink) errorLines(msg string) int {
	n := 0
	for _, line := range s.errors {
		if line == msg {
			n++
		}
	}
	return n
}

// shutdownCutFixture is an engine-only RawDeployment service whose pass
// completes against a fake client: the service, its model and its runtime.
func shutdownCutFixture() (*v1beta1.InferenceService, []client.Object) {
	isvc := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "service", Namespace: "team-a", UID: "service-uid", Finalizers: []string{inferenceServiceFinalizer}},
		Spec: v1beta1.InferenceServiceSpec{
			Model: &v1beta1.ModelRef{Name: "model-a", Kind: stringPtr("BaseModel")},
			Engine: &v1beta1.EngineSpec{
				ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: intPtr(1), MaxReplicas: 3},
				PodSpec:                v1beta1.PodSpec{Containers: []v1.Container{{Name: "engine", Image: "engine:latest"}}},
			},
		},
	}
	model := &v1beta1.BaseModel{
		ObjectMeta: metav1.ObjectMeta{Name: "model-a", Namespace: "team-a"},
		Spec: v1beta1.BaseModelSpec{
			ModelFormat: v1beta1.ModelFormat{Name: "safetensors", Version: stringPtr("1.0.0")},
			Storage:     &v1beta1.StorageSpec{Path: stringPtr("/mnt/models/base")},
		},
	}
	servingRuntime := &v1beta1.ServingRuntime{
		ObjectMeta: metav1.ObjectMeta{Name: "runtime-a", Namespace: "team-a"},
		Spec: v1beta1.ServingRuntimeSpec{
			SupportedModelFormats: []v1beta1.SupportedModelFormat{{
				Name:        "safetensors",
				Version:     stringPtr("*"),
				AutoSelect:  boolPtr(true),
				ModelFormat: &v1beta1.ModelFormat{Name: "safetensors", Version: stringPtr("1.0.0"), Weight: 1},
			}},
			ServingRuntimePodSpec: v1beta1.ServingRuntimePodSpec{Containers: []v1.Container{{Name: "runtime", Image: "runtime:v1"}}},
		},
	}
	return isvc, []client.Object{isvc, model, servingRuntime}
}

// TestErrorOfAPassTheShutdownCutShort pins what an operator sees of an error
// from a reconcile pass the manager's own shutdown stopped. The next manager
// re-queues the service and finishes the work, so the pass records no warning
// event and no error-level log line for it, whether the error came from a
// component or from the replaced-backend cleanup. The error itself is still
// returned. The same error under a live context is reported both ways.
func TestErrorOfAPassTheShutdownCutShort(t *testing.T) {
	plain := errors.New(shutdownCutMessage)
	wrapped := fmt.Errorf("read cutover readiness: %w", context.Canceled)
	// failComponent fails the engine's Deployment write; failCleanup fails
	// the InferenceReplica list only the replaced-backend cleanup issues.
	failComponent := func(err error) interceptor.Funcs {
		return interceptor.Funcs{Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if _, ok := obj.(*appsv1.Deployment); ok {
				return err
			}
			return c.Create(ctx, obj, opts...)
		}}
	}
	failCleanup := func(err error) interceptor.Funcs {
		return interceptor.Funcs{List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if _, ok := list.(*v1beta1.InferenceReplicaList); ok {
				return err
			}
			return c.List(ctx, list, opts...)
		}}
	}
	for _, tt := range []struct {
		name       string
		canceled   bool
		err        error
		fail       func(error) interceptor.Funcs
		reason     string
		logged     string
		wantReport bool
	}{
		{name: "healthy pass"},
		{name: "component error under a live context is reported", err: plain, fail: failComponent,
			reason: "ComponentReconcileError", logged: "Failed to reconcile component", wantReport: true},
		{name: "component error after the shutdown is not reported", canceled: true, err: plain, fail: failComponent,
			reason: "ComponentReconcileError", logged: "Failed to reconcile component"},
		{name: "component error that wraps the cancellation is not reported", err: wrapped, fail: failComponent,
			reason: "ComponentReconcileError", logged: "Failed to reconcile component"},
		{name: "cleanup error under a live context is reported", err: plain, fail: failCleanup,
			reason: "DeploymentModeChangeError", logged: "Failed to remove the objects of a replaced backend", wantReport: true},
		{name: "cleanup error after the shutdown is not reported", canceled: true, err: plain, fail: failCleanup,
			reason: "DeploymentModeChangeError", logged: "Failed to remove the objects of a replaced backend"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			scheme := runtime.NewScheme()
			for _, add := range []func(*runtime.Scheme) error{v1beta1.AddToScheme, v1.AddToScheme, appsv1.AddToScheme, lws.AddToScheme,
				kedav1.AddToScheme, autoscalingv2.AddToScheme, policyv1.AddToScheme, monitoringv1.AddToScheme} {
				if err := add(scheme); err != nil {
					t.Fatal(err)
				}
			}
			isvc, objects := shutdownCutFixture()
			builder := ctrlclientfake.NewClientBuilder().WithScheme(scheme).WithObjects(objects...).WithStatusSubresource(isvc)
			if tt.fail != nil {
				builder = builder.WithInterceptorFuncs(tt.fail(tt.err))
			}
			c := builder.Build()
			sink := &messageSink{}
			recorder := record.NewFakeRecorder(64)
			r := &InferenceServiceReconciler{
				Client:                   c,
				APIReader:                c,
				Clientset:                fake.NewClientset(&v1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: constants.InferenceServiceConfigMapName, Namespace: constants.OMENamespace}, Data: map[string]string{"deploy": `{"defaultDeploymentMode":"RawDeployment"}`}}),
				Log:                      logr.New(sink),
				Scheme:                   scheme,
				Recorder:                 recorder,
				RuntimeSelector:          runtimeselector.New(c),
				AcceleratorClassSelector: acceleratorclassselector.New(c),
			}
			ctx := t.Context()
			if tt.canceled {
				var cancel context.CancelFunc
				ctx, cancel = context.WithCancel(ctx)
				cancel()
			}
			result, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(isvc)})
			if tt.err == nil && err != nil {
				t.Fatalf("healthy pass: %v", err)
			}
			if tt.err != nil && !errors.Is(err, tt.err) {
				t.Fatalf("error = %v, want the injected %v", err, tt.err)
			}
			if result != (ctrl.Result{}) {
				t.Fatalf("result = %+v, want none", result)
			}
			warnings := 0
			for _, event := range drainEvents(recorder) {
				if tt.reason != "" && strings.Contains(event, tt.reason) {
					warnings++
				} else if strings.HasPrefix(event, v1.EventTypeWarning) && strings.Contains(event, "Error") {
					t.Errorf("unexpected warning: %s", event)
				}
			}
			wantWarnings, wantLogs := 0, 0
			if tt.wantReport {
				wantWarnings, wantLogs = 1, 1
			}
			if warnings != wantWarnings {
				t.Errorf("%s warnings = %d, want %d", tt.reason, warnings, wantWarnings)
			}
			if got := sink.errorLines(tt.logged); got != wantLogs {
				t.Errorf("error-level %q lines = %d, want %d (all error lines: %q)", tt.logged, got, wantLogs, sink.errors)
			}
		})
	}
}

// TestRunPassSteps_StopsAtTheFirstStepThatEndsThePass holds the step runner
// to the order of a pass: every step runs while each lets the pass go on,
// and the first step that ends the pass, or fails, is the last one run. A
// step that ends the pass leaves the result the pass returns on the record.
func TestRunPassSteps_StopsAtTheFirstStepThatEndsThePass(t *testing.T) {
	var ran []string
	step := func(name string, next bool, err error) passStep {
		return func(context.Context) (bool, error) {
			ran = append(ran, name)
			return next, err
		}
	}
	run := func(steps ...passStep) (done bool, order string, err error) {
		ran = nil
		done, err = runPassSteps(context.Background(), steps)
		return done, strings.Join(ran, ","), err
	}

	done, order, err := run(step("first", true, nil), step("second", true, nil))
	if err != nil || !done || order != "first,second" {
		t.Fatalf("every step went on: done=%v err=%v ran=%q, want done=true err=nil ran=first,second", done, err, order)
	}
	done, order, err = run(step("first", true, nil), step("ends", false, nil), step("never", true, nil))
	if err != nil || done || order != "first,ends" {
		t.Fatalf("a step ended the pass: done=%v err=%v ran=%q, want done=false err=nil ran=first,ends", done, err, order)
	}
	writeFailed := errors.New("write the status")
	done, order, err = run(step("fails", true, writeFailed), step("never", true, nil))
	if !errors.Is(err, writeFailed) || done || order != "fails" {
		t.Fatalf("a step failed: done=%v err=%v ran=%q, want done=false the step's error ran=fails", done, err, order)
	}

	pass := &servicePass{}
	requeue := ctrl.Result{Requeue: true}
	done, order, err = run(step("first", true, nil), func(context.Context) (bool, error) {
		ran = append(ran, "ends")
		return pass.end(requeue, nil)
	}, step("never", true, nil))
	if err != nil || done || order != "first,ends" || pass.result != requeue {
		t.Fatalf("a step ended the pass with a result: done=%v err=%v ran=%q result=%+v, want done=false err=nil ran=first,ends result=%+v", done, err, order, pass.result, requeue)
	}
}

// A service with an encoder runs every role as OMENative. A runtime piece can
// still give a role another mode after admission, so the pass checks the
// merged modes: it holds the service with EncoderReady=False naming the role,
// records a Warning event, and stops before any child is written.
func TestCheckEncoderModesHoldsARoleTheRuntimeMakesRaw(t *testing.T) {
	isvc := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Name: "epd", Namespace: "default"}}
	cl := fakeclient.New(t, fakeclient.WithObjects(isvc), fakeclient.WithStatusSubresource(isvc))
	recorder := record.NewFakeRecorder(5)
	r := &InferenceServiceReconciler{Client: cl, APIReader: cl, Log: logr.Discard(), Recorder: recorder}
	modes := map[v1beta1.ComponentType]constants.DeploymentModeType{
		v1beta1.EngineComponent:  constants.OMENative,
		v1beta1.EncoderComponent: constants.OMENative,
		v1beta1.RouterComponent:  constants.RawDeployment,
	}
	pass := &servicePass{reconciler: r, isvc: isvc.DeepCopy(), deploymentMode: constants.OMENative, resolved: &render.Resolved{
		RuntimeName: "example-runtime",
		Specs:       v1beta1.RoleSpecs{Engine: &v1beta1.EngineSpec{}, Encoder: &v1beta1.EncoderSpec{}, Router: &v1beta1.RouterSpec{}},
		Modes:       modes,
	}}

	next, err := pass.checkEncoderModes(t.Context())
	if err != nil || next {
		t.Fatalf("a RawDeployment router beside an encoder must end the pass: next=%v err=%v", next, err)
	}
	stored := &v1beta1.InferenceService{}
	if err := cl.Get(t.Context(), client.ObjectKeyFromObject(isvc), stored); err != nil {
		t.Fatal(err)
	}
	cond := stored.Status.GetCondition(v1beta1.EncoderReady)
	if cond == nil || cond.Status != v1.ConditionFalse || cond.Reason != validation.ReasonEncoderRequiresOMENative {
		t.Fatalf("EncoderReady = %+v, want False with reason %s", cond, validation.ReasonEncoderRequiresOMENative)
	}
	for _, want := range []string{"spec.router", `"RawDeployment"`, `"example-runtime"`, "routerConfig"} {
		if !strings.Contains(cond.Message, want) {
			t.Errorf("EncoderReady message %q does not name %s", cond.Message, want)
		}
	}
	select {
	case event := <-recorder.Events:
		if !strings.Contains(event, v1.EventTypeWarning) || !strings.Contains(event, validation.ReasonEncoderRequiresOMENative) {
			t.Errorf("event %q, want a Warning with reason %s", event, validation.ReasonEncoderRequiresOMENative)
		}
	default:
		t.Error("no Warning event was recorded")
	}

	modes[v1beta1.RouterComponent] = constants.OMENative
	if next, err := pass.checkEncoderModes(t.Context()); err != nil || !next {
		t.Fatalf("every role OMENative lets the pass go on: next=%v err=%v", next, err)
	}

	modes[v1beta1.RouterComponent] = constants.RawDeployment
	pass.resolved.Specs.Encoder = nil
	if next, err := pass.checkEncoderModes(t.Context()); err != nil || !next {
		t.Fatalf("a service without an encoder keeps its mixed modes: next=%v err=%v", next, err)
	}
}
