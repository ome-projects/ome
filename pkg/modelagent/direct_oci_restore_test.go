package modelagent

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/oracle/oci-go-sdk/v65/objectstorage"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"
	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	omefake "sigs.k8s.io/ome/pkg/client/clientset/versioned/fake"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/modelparser"
	"sigs.k8s.io/ome/pkg/ociobjectstore"
)

type testOCIRestoreStore struct {
	list      func(ociobjectstore.ObjectURI) ([]objectstorage.ObjectSummary, error)
	validate  localCopyValidator
	download  func(context.Context, []ociobjectstore.ObjectURI, string) error
	downloads int
}

func (s *testOCIRestoreStore) ListObjects(uri ociobjectstore.ObjectURI) ([]objectstorage.ObjectSummary, error) {
	return s.list(uri)
}
func (s *testOCIRestoreStore) IsLocalCopyValid(uri ociobjectstore.ObjectURI, path string) (bool, error) {
	return s.validate(uri, path)
}
func (s *testOCIRestoreStore) BulkDownloadContext(ctx context.Context, uris []ociobjectstore.ObjectURI, path string, _ int, _ ...ociobjectstore.DownloadOption) error {
	s.downloads++
	return s.download(ctx, uris, path)
}

func newDirectOCIRestoreFixture(t *testing.T) (*Gopher, *GopherTask, *testOCIRestoreStore) {
	t.Helper()
	s, task := newDirectEvictionFixture(t, "oci://n/ns/b/bucket/o/model")
	s.taskQueue = newGopherTaskQueue()
	s.modelVerificationLimiter = newVerificationLimiter(2)
	s.modelConfigParser = modelparser.NewModelConfigParser(s.omeClient, s.logger)
	task.TaskType = Download
	task.BaseModel.Annotations = map[string]string{testRestoreAnnotation: "request-1"}
	_, err := s.omeClient.OmeV1beta1().BaseModels(task.BaseModel.Namespace).Update(context.Background(), task.BaseModel, metav1.UpdateOptions{})
	require.NoError(t, err)
	store := &testOCIRestoreStore{
		list: func(uri ociobjectstore.ObjectURI) ([]objectstorage.ObjectSummary, error) {
			return []objectstorage.ObjectSummary{{Name: ptr(strings.TrimSuffix(uri.Prefix, "/") + "/weights")}}, nil
		},
		validate: func(_ ociobjectstore.ObjectURI, path string) (bool, error) {
			b, err := os.ReadFile(path)
			if os.IsNotExist(err) {
				return false, nil
			}
			return string(b) == "model", err
		},
		download: func(_ context.Context, uris []ociobjectstore.ObjectURI, path string) error {
			for _, uri := range uris {
				file := filepath.Join(path, ociobjectstore.TrimObjectPrefix(uri.ObjectName, uri.Prefix))
				if _, err := os.Stat(file); err == nil {
					continue
				} // override=false
				if err := os.MkdirAll(filepath.Dir(file), 0o755); err != nil {
					return err
				}
				if err := os.WriteFile(file, []byte("model"), 0o600); err != nil {
					return err
				}
			}
			return nil
		},
	}
	return s, task, store
}

func runDirectOCIRestore(s *Gopher, task *GopherTask, store ociModelStore) error {
	return s.processTaskWithSourceAdapters(task, true, nil, func(ctx context.Context, uri *ociobjectstore.ObjectURI, path string, task *GopherTask) error {
		return s.downloadModelWithStore(ctx, uri, path, task, store)
	})
}

func TestDirectOCIRestoreValidatesConfiguredDirectory(t *testing.T) {
	for _, state := range []string{"healthy", "missing", "incomplete", "corrupt"} {
		t.Run(state, func(t *testing.T) {
			s, task, store := newDirectOCIRestoreFixture(t)
			path := *task.BaseModel.Spec.Storage.Path
			switch state {
			case "missing":
				require.NoError(t, os.RemoveAll(path))
			case "incomplete":
				require.NoError(t, os.Remove(filepath.Join(path, "weights")))
			case "corrupt":
				require.NoError(t, os.WriteFile(filepath.Join(path, "weights"), []byte("wrong"), 0o600))
			}
			require.NoError(t, runDirectOCIRestore(s, task, store))
			if state == "healthy" {
				require.Zero(t, store.downloads)
			} else {
				require.Equal(t, 1, store.downloads)
			}
			b, err := os.ReadFile(filepath.Join(path, "weights"))
			require.NoError(t, err)
			require.Equal(t, "model", string(b))
			cm, err := s.configMapReconciler.getConfigMap(context.Background())
			require.NoError(t, err)
			entry, err := existingModelEntry(cm.Data, getModelID(task.BaseModel, nil))
			require.NoError(t, err)
			require.Equal(t, ModelStatusReady, entry.Status)
			require.Equal(t, "request-1", entry.ArtifactRehydrationID)
			require.Equal(t, task.BaseModel.UID, entry.ModelUID)
			require.Empty(t, entry.HfArtifactKey)
			node, err := s.kubeClient.CoreV1().Nodes().Get(context.Background(), s.configMapReconciler.nodeName, metav1.GetOptions{})
			require.NoError(t, err)
			key, err := getModelLabelKey(&NodeLabelOp{BaseModel: task.BaseModel})
			require.NoError(t, err)
			require.Equal(t, string(Ready), node.Labels[key])
		})
	}
}

func TestDirectOCIRestoreFiltersReplicationMarkers(t *testing.T) {
	for _, state := range []string{"healthy", "corrupt", "markers only"} {
		t.Run(state, func(t *testing.T) {
			s, task, store := newDirectOCIRestoreFixture(t)
			path := *task.BaseModel.Spec.Storage.Path
			if state != "healthy" {
				require.NoError(t, os.WriteFile(filepath.Join(path, "weights"), []byte("wrong"), 0o600))
			}
			marker := filepath.Join(path, constants.ArtifactCompleteMarkerFileName)
			require.NoError(t, os.WriteFile(marker, []byte("marker"), 0o600))
			store.list = func(ociobjectstore.ObjectURI) ([]objectstorage.ObjectSummary, error) {
				objects := []objectstorage.ObjectSummary{
					{Name: ptr("model/" + constants.ArtifactCompleteMarkerFileName)},
					{Name: ptr("model/" + constants.ArtifactUploadLockFileName)},
				}
				if state != "markers only" {
					objects = append(objects, objectstorage.ObjectSummary{Name: ptr("model/weights")})
				}
				return objects, nil
			}
			validate := store.validate
			store.validate = func(uri ociobjectstore.ObjectURI, path string) (bool, error) {
				require.Equal(t, "model/weights", uri.ObjectName)
				return validate(uri, path)
			}
			download := store.download
			store.download = func(ctx context.Context, uris []ociobjectstore.ObjectURI, path string) error {
				require.Len(t, uris, 1)
				require.Equal(t, "model/weights", uris[0].ObjectName)
				return download(ctx, uris, path)
			}
			err := runDirectOCIRestore(s, task, store)
			if state == "markers only" {
				require.ErrorContains(t, err, "no objects found")
				require.Zero(t, store.downloads)
			} else {
				require.NoError(t, err)
				contents, err := os.ReadFile(filepath.Join(path, "weights"))
				require.NoError(t, err)
				require.Equal(t, "model", string(contents))
			}
			contents, err := os.ReadFile(marker)
			require.NoError(t, err)
			require.Equal(t, "marker", string(contents))
		})
	}
}

func TestDirectOCIRestoreRequiresGuard(t *testing.T) {
	for _, typedNil := range []bool{false, true} {
		s, task, store := newDirectOCIRestoreFixture(t)
		path := *task.BaseModel.Spec.Storage.Path
		ctx := context.Background()
		if typedNil {
			ctx = context.WithValue(ctx, artifactRestoreGuardKey{}, (*artifactRestoreGuard)(nil))
		}
		var err error
		require.NotPanics(t, func() {
			err = s.downloadModelWithStore(ctx, &ociobjectstore.ObjectURI{Prefix: "model/"}, path, task, store)
		})
		require.ErrorContains(t, err, "restore guard")
		require.Zero(t, store.downloads)
		contents, err := os.ReadFile(filepath.Join(path, "weights"))
		require.NoError(t, err)
		require.Equal(t, "model", string(contents))
	}
}

func TestDirectOCIRestoreCleanupChecksArePerBatch(t *testing.T) {
	var baselineGets int
	for _, names := range [][]string{{"weights"}, {"weights", "second", "third", "fourth"}} {
		t.Run(strings.Join(names, "+"), func(t *testing.T) {
			s, task, store := newDirectOCIRestoreFixture(t)
			path := *task.BaseModel.Spec.Storage.Path
			var objects []ociobjectstore.ObjectURI
			for _, name := range names {
				require.NoError(t, os.WriteFile(filepath.Join(path, name), []byte("wrong"), 0o600))
				objects = append(objects, ociobjectstore.ObjectURI{Prefix: "model/", ObjectName: "model/" + name})
			}
			client, kube := s.omeClient.(*omefake.Clientset), s.kubeClient.(*fake.Clientset)
			client.ClearActions()
			kube.ClearActions()
			valid, err := s.inspectAndPrepareDirectOCI(s.artifactRestoreContext(context.Background(), task), task, path, objects, store)
			require.NoError(t, err)
			require.False(t, valid)
			for _, name := range names {
				_, err := os.Stat(filepath.Join(path, name))
				require.True(t, os.IsNotExist(err))
			}
			gets := 0
			for _, action := range append(client.Actions(), kube.Actions()...) {
				if action.Matches("get", "basemodels") || action.Matches("get", "nodes") {
					gets++
				}
			}
			if len(names) == 1 {
				require.Positive(t, gets)
				baselineGets = gets
			} else {
				require.Equal(t, baselineGets, gets, "cleanup authority reads must not grow with the number of invalid files")
			}
		})
	}
}

func TestDirectOCIRestoreInspectionErrorsPreserveBytes(t *testing.T) {
	for _, failure := range []string{"list", "empty", "nil name", "mixed nil name", "unsafe", "inspection after invalid", "directory"} {
		t.Run(failure, func(t *testing.T) {
			s, task, store := newDirectOCIRestoreFixture(t)
			path := filepath.Join(*task.BaseModel.Spec.Storage.Path, "weights")
			require.NoError(t, os.WriteFile(path, []byte("wrong"), 0o600))
			store.list = func(uri ociobjectstore.ObjectURI) ([]objectstorage.ObjectSummary, error) {
				switch failure {
				case "list":
					return nil, errors.New("authorization denied")
				case "empty":
					return nil, nil
				case "nil name":
					return []objectstorage.ObjectSummary{{}}, nil
				case "mixed nil name":
					return []objectstorage.ObjectSummary{{Name: ptr("model/weights")}, {}}, nil
				case "unsafe":
					return []objectstorage.ObjectSummary{{Name: ptr("model/weights")}, {Name: ptr("model/../outside")}}, nil
				default:
					return []objectstorage.ObjectSummary{{Name: ptr("model/weights")}, {Name: ptr("model/second")}}, nil
				}
			}
			if failure == "inspection after invalid" {
				validate := store.validate
				store.validate = func(uri ociobjectstore.ObjectURI, path string) (bool, error) {
					if uri.ObjectName == "model/second" {
						return false, errors.New("metadata unavailable")
					}
					return validate(uri, path)
				}
			}
			if failure == "directory" {
				require.NoError(t, os.Mkdir(filepath.Join(*task.BaseModel.Spec.Storage.Path, "second"), 0o755))
			}
			require.Error(t, runDirectOCIRestore(s, task, store))
			require.Zero(t, store.downloads)
			b, err := os.ReadFile(path)
			require.NoError(t, err)
			require.Equal(t, "wrong", string(b))
		})
	}
}

func TestDirectOCIRestorePeriodicRecovery(t *testing.T) {
	s, _, store := newDirectOCIRestoreFixture(t)
	require.NoError(t, s.recoverArtifactReports(context.Background()))
	require.Equal(t, 1, s.taskQueue.len())
	require.NoError(t, runDirectOCIRestore(s, popArtifactRecovery(t, s), store))
	require.Zero(t, store.downloads)
	require.NoError(t, s.recoverArtifactReports(context.Background()))
	require.Zero(t, s.taskQueue.len())
}

func TestDirectOCIRestoreFilteredRecovery(t *testing.T) {
	for _, shape := range []string{"BM.GPU.H100.8", "unknown"} {
		t.Run(shape, func(t *testing.T) {
			s, task, store := newDirectOCIRestoreFixture(t)
			task.BaseModel.Spec.ModelFormat.Name = constants.TensorRTLLM
			_, err := s.omeClient.OmeV1beta1().BaseModels(task.BaseModel.Namespace).Update(context.Background(), task.BaseModel, metav1.UpdateOptions{})
			require.NoError(t, err)
			node, err := s.kubeClient.CoreV1().Nodes().Get(context.Background(), s.configMapReconciler.nodeName, metav1.GetOptions{})
			require.NoError(t, err)
			node.Labels[constants.NodeInstanceShapeLabel] = shape
			_, err = s.kubeClient.CoreV1().Nodes().Update(context.Background(), node, metav1.UpdateOptions{})
			require.NoError(t, err)
			store.list = func(ociobjectstore.ObjectURI) ([]objectstorage.ObjectSummary, error) {
				return []objectstorage.ObjectSummary{{Name: ptr("model/H100/weights")}, {Name: ptr("model/A100-80G/weights")}, {Name: ptr("model/config.json")}}, nil
			}
			validate := store.validate
			store.validate = func(uri ociobjectstore.ObjectURI, path string) (bool, error) {
				require.Equal(t, "model/H100/weights", uri.ObjectName)
				return validate(uri, path)
			}
			download := store.download
			store.download = func(ctx context.Context, uris []ociobjectstore.ObjectURI, path string) error {
				require.Len(t, uris, 1)
				require.Equal(t, "model/H100/weights", uris[0].ObjectName)
				return download(ctx, uris, path)
			}
			require.NoError(t, s.recoverArtifactReports(context.Background()))
			recovery := popArtifactRecovery(t, s)
			if shape == "unknown" {
				require.ErrorContains(t, runDirectOCIRestore(s, recovery, store), "no suitable objects")
				require.Zero(t, store.downloads)
				return
			}
			require.Equal(t, "H100", recovery.TensorRTLLMShapeFilter.ShapeAlias)
			require.NoError(t, runDirectOCIRestore(s, recovery, store))
			require.Equal(t, 1, store.downloads)
			require.FileExists(t, filepath.Join(*task.BaseModel.Spec.Storage.Path, "H100/weights"))
			require.NoFileExists(t, filepath.Join(*task.BaseModel.Spec.Storage.Path, "A100-80G/weights"))
			require.NoError(t, s.recoverArtifactReports(context.Background()))
			require.Zero(t, s.taskQueue.len())
		})
	}
}

func TestDirectOCIRestoreDoesNotAdoptResidentSharedEligiblePath(t *testing.T) {
	s, task, store := newDirectOCIRestoreFixture(t)
	sha := strings.Repeat("a", 40)
	task.BaseModel.Annotations[hfModelIDAnnotationKey], task.BaseModel.Annotations[hfSHAAnnotationKey] = "org/model", sha
	task.BaseModel.Spec.Storage.StorageUri = ptr("oci://n/ns/b/bucket/o/org/model/" + sha)
	policy := v1beta1.ReuseIfExists
	task.BaseModel.Spec.Storage.DownloadPolicy = &policy
	_, err := s.omeClient.OmeV1beta1().BaseModels(task.BaseModel.Namespace).Update(context.Background(), task.BaseModel, metav1.UpdateOptions{})
	require.NoError(t, err)
	_, eligible, err := newHfArtifactTaskInputForOCI(task, task.BaseModel.Spec.Storage, s.modelRootDir)
	require.NoError(t, err)
	require.True(t, eligible)
	task.SharedArtifact = true
	require.NoError(t, runDirectOCIRestore(s, task, store))
	require.Zero(t, store.downloads)
	info, err := os.Lstat(*task.BaseModel.Spec.Storage.Path)
	require.NoError(t, err)
	require.True(t, info.IsDir())
}

func TestDirectOCIRestoreRequiresFinalIntegrity(t *testing.T) {
	for _, failure := range []string{"invalid bytes", "verification error"} {
		t.Run(failure, func(t *testing.T) {
			s, task, store := newDirectOCIRestoreFixture(t)
			path := filepath.Join(*task.BaseModel.Spec.Storage.Path, "weights")
			require.NoError(t, os.Remove(path))
			store.download = func(context.Context, []ociobjectstore.ObjectURI, string) error {
				return os.WriteFile(path, []byte("wrong"), 0o600)
			}
			validate := store.validate
			store.validate = func(uri ociobjectstore.ObjectURI, path string) (bool, error) {
				if store.downloads > 0 && failure == "verification error" {
					return false, errors.New("remote metadata unavailable")
				}
				return validate(uri, path)
			}
			require.Error(t, runDirectOCIRestore(s, task, store))
			require.Equal(t, 1, store.downloads)
			require.Error(t, s.validateArtifactRestoreReport(context.Background(), task))
		})
	}
}

func TestDirectOCIRestoreRepairReferences(t *testing.T) {
	for _, reference := range []string{"direct", "local", "Shared", "during withdrawal", "receipt during withdrawal"} {
		t.Run(reference, func(t *testing.T) {
			s, task, store := newDirectOCIRestoreFixture(t)
			path := *task.BaseModel.Spec.Storage.Path
			require.NoError(t, os.WriteFile(filepath.Join(path, "weights"), []byte("wrong"), 0o600))
			insert := func() {
				if reference == "Shared" {
					require.NoError(t, os.Symlink(path, filepath.Join(s.modelRootDir, "borrower")))
					return
				}
				if reference == "receipt during withdrawal" {
					client := s.kubeClient.(*fake.Clientset)
					object, err := client.Tracker().Get(corev1.SchemeGroupVersion.WithResource("configmaps"), s.configMapReconciler.namespace, s.configMapReconciler.nodeName)
					require.NoError(t, err)
					cm := object.(*corev1.ConfigMap)
					key := getModelID(task.BaseModel, nil)
					entry, err := existingModelEntry(cm.Data, key)
					require.NoError(t, err)
					entry.DirectArtifactPendingDeletion = &DirectArtifactPendingDeletion{ModelUID: task.BaseModel.UID, Path: path}
					_, err = writeModelEntry(cm.Data, key, entry)
					require.NoError(t, err)
					require.NoError(t, client.Tracker().Update(corev1.SchemeGroupVersion.WithResource("configmaps"), cm, cm.Namespace))
					return
				}
				borrower := task.BaseModel.DeepCopy()
				borrower.Name, borrower.UID, borrower.Annotations = "borrower", "borrower-uid", nil
				if reference == "local" {
					borrower.Spec.Storage.StorageUri, borrower.Spec.Storage.Path = ptr("local://"+path), nil
				}
				_, err := s.omeClient.OmeV1beta1().BaseModels(borrower.Namespace).Create(context.Background(), borrower, metav1.CreateOptions{})
				require.NoError(t, err)
			}
			if strings.Contains(reference, "withdrawal") {
				scanned, injected := false, false
				s.omeClient.(*omefake.Clientset).PrependReactor("list", "basemodels", func(ktesting.Action) (bool, runtime.Object, error) { scanned = true; return false, nil, nil })
				s.kubeClient.(*fake.Clientset).PrependReactor("get", "nodes", func(ktesting.Action) (bool, runtime.Object, error) {
					if scanned && !injected {
						injected = true
						insert()
					}
					return false, nil, nil
				})
			} else {
				insert()
			}
			require.Error(t, runDirectOCIRestore(s, task, store))
			require.Zero(t, store.downloads)
			b, err := os.ReadFile(filepath.Join(path, "weights"))
			require.NoError(t, err)
			require.Equal(t, "wrong", string(b))
		})
	}
}

func TestDirectOCIRestoreCancellationRetainsWriterLock(t *testing.T) {
	s, task, store := newDirectOCIRestoreFixture(t)
	path := *task.BaseModel.Spec.Storage.Path
	require.NoError(t, os.Remove(filepath.Join(path, "weights")))
	started, release := make(chan context.Context, 1), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	download := store.download
	store.download = func(ctx context.Context, uris []ociobjectstore.ObjectURI, path string) error {
		started <- ctx
		<-release
		return download(ctx, uris, path)
	}
	done := make(chan error, 1)
	go func() { done <- runDirectOCIRestore(s, task, store) }()
	writerCtx := <-started
	current := task.BaseModel.DeepCopy()
	current.Annotations = map[string]string{artifactResidencyAnnotation: "Evicted"}
	_, err := s.omeClient.OmeV1beta1().BaseModels(current.Namespace).Update(context.Background(), current, metav1.UpdateOptions{})
	require.NoError(t, err)
	eviction := &GopherTask{TaskType: Evict, BaseModel: current}
	require.NoError(t, s.processTask(eviction))
	require.ErrorIs(t, writerCtx.Err(), context.Canceled)
	lock, acquired, err := tryHfArtifactChildFileLock(hfArtifactTaskInput{ModelStoreRoot: s.modelRootDir, ChildModelPath: path})
	require.NoError(t, err)
	if acquired {
		_ = lock.Close()
	}
	require.False(t, acquired)
	unblock()
	require.ErrorIs(t, <-done, context.Canceled)
	require.Same(t, eviction, receiveDirectRetry(t, s))
	require.NoError(t, s.processTask(eviction))
	require.NoDirExists(t, path)
}

func TestDirectOCIRestoreRechecksAuthority(t *testing.T) {
	for _, test := range []struct{ stage, change string }{
		{"list", "request"}, {"inspection", "source"}, {"transfer", "model"},
		{"transfer", "node"}, {"transfer", "path"}, {"transfer", "placement"},
		{"report", "request"}, {"labels", "evicted"},
	} {
		t.Run(test.stage+"/"+test.change, func(t *testing.T) {
			s, task, store := newDirectOCIRestoreFixture(t)
			injected := false
			mutate := func() {
				if !injected {
					injected = true
					changeDirectHfRestoreAuthority(t, s, task, test.change)
				}
			}
			switch test.stage {
			case "list":
				list := store.list
				store.list = func(uri ociobjectstore.ObjectURI) ([]objectstorage.ObjectSummary, error) { mutate(); return list(uri) }
			case "inspection":
				validate := store.validate
				store.validate = func(uri ociobjectstore.ObjectURI, path string) (bool, error) { mutate(); return validate(uri, path) }
			case "transfer":
				require.NoError(t, os.Remove(filepath.Join(*task.BaseModel.Spec.Storage.Path, "weights")))
				download := store.download
				store.download = func(ctx context.Context, uris []ociobjectstore.ObjectURI, path string) error {
					err := download(ctx, uris, path)
					mutate()
					return err
				}
			case "report":
				s.kubeClient.(*fake.Clientset).PrependReactor("update", "configmaps", func(action ktesting.Action) (bool, runtime.Object, error) {
					cm := action.(ktesting.UpdateAction).GetObject().(*corev1.ConfigMap)
					entry, err := existingModelEntry(cm.Data, getModelID(task.BaseModel, nil))
					require.NoError(t, err)
					if entry.ArtifactRehydrationID == "" {
						return false, nil, nil
					}
					mutate()
					return true, nil, apierrors.NewConflict(schema.GroupResource{Resource: "configmaps"}, cm.Name, errors.New("conflict"))
				})
			case "labels":
				s.nodeLabelReconciler.opRetry = 2
				s.kubeClient.(*fake.Clientset).PrependReactor("patch", "nodes", func(action ktesting.Action) (bool, runtime.Object, error) {
					if !strings.Contains(string(action.(ktesting.PatchAction).GetPatch()), string(Ready)) {
						return false, nil, nil
					}
					mutate()
					return true, nil, errors.New("retry labels")
				})
			}
			err := runDirectOCIRestore(s, task, store)
			if test.change == "source" || test.change == "path" {
				require.NoError(t, err)
				refreshed := receiveDirectRetry(t, s)
				require.Equal(t, DownloadOverride, refreshed.TaskType)
				require.Equal(t, task.BaseModel.UID, refreshed.BaseModel.UID)
			} else {
				require.Error(t, err)
			}
			require.True(t, injected)
			node, err := s.kubeClient.CoreV1().Nodes().Get(context.Background(), s.configMapReconciler.nodeName, metav1.GetOptions{})
			require.NoError(t, err)
			key, err := getModelLabelKey(&NodeLabelOp{BaseModel: task.BaseModel})
			require.NoError(t, err)
			require.NotEqual(t, string(Ready), node.Labels[key])
		})
	}
}

func TestDirectOCIRestoreLostPublicationRecovers(t *testing.T) {
	for _, stage := range []string{"report", "labels", "missing entry"} {
		t.Run(stage, func(t *testing.T) {
			s, task, store := newDirectOCIRestoreFixture(t)
			client := s.kubeClient.(*fake.Clientset)
			injected := false
			client.PrependReactor("update", "configmaps", func(action ktesting.Action) (bool, runtime.Object, error) {
				if injected || stage != "report" {
					return false, nil, nil
				}
				cm := action.(ktesting.UpdateAction).GetObject().(*corev1.ConfigMap)
				entry, err := existingModelEntry(cm.Data, getModelID(task.BaseModel, nil))
				require.NoError(t, err)
				if entry.ArtifactRehydrationID == "" {
					return false, nil, nil
				}
				lock, acquired, err := tryHfArtifactChildFileLock(hfArtifactTaskInput{ModelStoreRoot: s.modelRootDir, ChildModelPath: *task.BaseModel.Spec.Storage.Path})
				require.NoError(t, err)
				if acquired {
					_ = lock.Close()
				}
				require.False(t, acquired)
				injected = true
				require.NoError(t, client.Tracker().Update(corev1.SchemeGroupVersion.WithResource("configmaps"), cm, cm.Namespace))
				return true, nil, errors.New("lost report response")
			})
			client.PrependReactor("patch", "nodes", func(action ktesting.Action) (bool, runtime.Object, error) {
				if !strings.Contains(string(action.(ktesting.PatchAction).GetPatch()), string(Ready)) {
					return false, nil, nil
				}
				object, err := client.Tracker().Get(corev1.SchemeGroupVersion.WithResource("configmaps"), s.configMapReconciler.namespace, s.configMapReconciler.nodeName)
				require.NoError(t, err)
				entry, err := existingModelEntry(object.(*corev1.ConfigMap).Data, getModelID(task.BaseModel, nil))
				require.NoError(t, err)
				require.Equal(t, "request-1", entry.ArtifactRehydrationID)
				if injected || stage != "labels" {
					return false, nil, nil
				}
				injected = true
				return true, nil, errors.New("unavailable labels")
			})
			if stage == "missing entry" {
				require.NoError(t, runDirectOCIRestore(s, task, store))
				cm, err := s.configMapReconciler.getConfigMap(context.Background())
				require.NoError(t, err)
				delete(cm.Data, getModelID(task.BaseModel, nil))
				_, err = client.CoreV1().ConfigMaps(cm.Namespace).Update(context.Background(), cm, metav1.UpdateOptions{})
				require.NoError(t, err)
			} else {
				require.Error(t, runDirectOCIRestore(s, task, store))
				require.True(t, injected)
			}
			s.configMapReconciler = NewConfigMapReconciler(s.configMapReconciler.nodeName, s.configMapReconciler.namespace, client, s.logger)
			WithArtifactEviction(s.omeClient)(s)
			s.hfArtifactHandlerOnce, s.taskQueue = sync.Once{}, newGopherTaskQueue()
			s.sharedHfArtifactHandler()
			require.NoError(t, s.recoverArtifactReports(context.Background()))
			recovery := popArtifactRecovery(t, s)
			require.NoError(t, runDirectOCIRestore(s, recovery, store))
			require.Zero(t, store.downloads)
			require.NoError(t, s.validateArtifactRestoreReport(context.Background(), task))
			require.NoError(t, s.recoverArtifactReports(context.Background()))
			require.Zero(t, s.taskQueue.len())
			require.NoError(t, runDirectOCIRestore(s, recovery, store))
		})
	}
}

func TestDirectOCIRestorePendingOldPathAndPolicy(t *testing.T) {
	for _, reuse := range []bool{false, true} {
		t.Run(map[bool]string{false: "default", true: "reuse"}[reuse], func(t *testing.T) {
			s, task, store := newDirectOCIRestoreFixture(t)
			oldPath, err := s.directEvictionPath(*task.BaseModel.Spec.Storage.Path)
			require.NoError(t, err)
			require.NoError(t, s.configMapReconciler.mutateConfigMapWithRetry(context.Background(), func(cm *corev1.ConfigMap) (bool, error) {
				key := getModelID(task.BaseModel, nil)
				entry, err := existingModelEntry(cm.Data, key)
				require.NoError(t, err)
				entry.ModelUID, entry.Status = task.BaseModel.UID, ModelStatusUpdating
				entry.DirectArtifactPendingDeletion = &DirectArtifactPendingDeletion{ModelUID: task.BaseModel.UID, Path: oldPath}
				return writeModelEntry(cm.Data, key, entry)
			}))
			task.BaseModel.Spec.Storage.Path = ptr(filepath.Join(s.modelRootDir, "new-destination"))
			if reuse {
				policy := v1beta1.ReuseIfExists
				task.BaseModel.Spec.Storage.DownloadPolicy = &policy
			}
			_, err = s.omeClient.OmeV1beta1().BaseModels(task.BaseModel.Namespace).Update(context.Background(), task.BaseModel, metav1.UpdateOptions{})
			require.NoError(t, err)
			list := store.list
			store.list = func(uri ociobjectstore.ObjectURI) ([]objectstorage.ObjectSummary, error) {
				require.NoDirExists(t, oldPath)
				return list(uri)
			}
			require.NoError(t, runDirectOCIRestore(s, task, store))
			info, err := os.Lstat(*task.BaseModel.Spec.Storage.Path)
			require.NoError(t, err)
			require.True(t, info.IsDir())
			require.Equal(t, 1, store.downloads)
		})
	}
}

func TestDirectOCIRestoreRecoveryPreservesExplicitOverride(t *testing.T) {
	s, task, store := newDirectOCIRestoreFixture(t)
	require.NoError(t, s.recoverArtifactReports(context.Background()))
	require.NoError(t, s.recoverArtifactReports(context.Background()))
	require.Equal(t, 1, s.taskQueue.len())
	override := &GopherTask{TaskType: DownloadOverride, BaseModel: task.BaseModel.DeepCopy()}
	s.enqueueTask(override)
	recovery, ok := s.taskQueue.popNormal()
	require.True(t, ok)
	require.NoError(t, runDirectOCIRestore(s, recovery, nil))
	queued, ok := s.taskQueue.popNormal()
	require.True(t, ok)
	require.Same(t, override, queued)
	require.NoError(t, runDirectOCIRestore(s, queued, store))
	require.Zero(t, store.downloads)
}

func TestOrdinaryOCIDownloadWithoutRestoreIsUnchanged(t *testing.T) {
	s, task, store := newDirectOCIRestoreFixture(t)
	task.BaseModel.Annotations = nil
	_, err := s.omeClient.OmeV1beta1().BaseModels(task.BaseModel.Namespace).Update(context.Background(), task.BaseModel, metav1.UpdateOptions{})
	require.NoError(t, err)
	require.NoError(t, runDirectOCIRestore(s, task, store))
	require.Equal(t, 1, store.downloads)
	cm, err := s.configMapReconciler.getConfigMap(context.Background())
	require.NoError(t, err)
	entry, err := existingModelEntry(cm.Data, getModelID(task.BaseModel, nil))
	require.NoError(t, err)
	require.Equal(t, ModelStatusReady, entry.Status)
	require.Empty(t, entry.ArtifactRehydrationID)
}

func TestDirectOCIRestoreAdmitsOrdinarySource(t *testing.T) {
	s, task := newDirectEvictionFixture(t, "oci://n/ns/b/bucket/o/model")
	task.TaskType = Download
	task.BaseModel.Annotations = map[string]string{testRestoreAnnotation: "request-1"}
	_, err := s.omeClient.OmeV1beta1().BaseModels(task.BaseModel.Namespace).Update(context.Background(), task.BaseModel, metav1.UpdateOptions{})
	require.NoError(t, err)
	expected := errors.New("ordinary OCI source reached")
	err = s.processTaskWithSourceAdapters(task, true, nil, func(context.Context, *ociobjectstore.ObjectURI, string, *GopherTask) error {
		return expected
	})
	require.ErrorContains(t, err, expected.Error())
}

func TestDirectOCIRestoreAfterEvictionWithUnattachedCopy(t *testing.T) {
	for _, scenario := range []string{"queued", "queued Updating", "during listing", "cluster copy", "recorded Ready", "Ready during withdrawal", "stale UID", "pending Direct cleanup", "pending Shared download", "different source", "different policy", "different format", "different model metadata", "different selector", "recorded config", "pending Shared cleanup", "local borrower", "deleting", "evicting", "missing UID", "unrecorded link", "retained corrupt files"} {
		t.Run(scenario, func(t *testing.T) {
			s, task, store := newDirectOCIRestoreFixture(t)
			ctx := context.Background()
			path := *task.BaseModel.Spec.Storage.Path
			eviction := task.BaseModel.DeepCopy()
			eviction.Annotations[artifactResidencyAnnotation] = "Evicted"
			_, err := s.omeClient.OmeV1beta1().BaseModels(eviction.Namespace).Update(ctx, eviction, metav1.UpdateOptions{})
			require.NoError(t, err)
			require.NoError(t, s.processTask(&GopherTask{TaskType: Evict, BaseModel: eviction}))
			require.NoDirExists(t, path)
			_, err = s.omeClient.OmeV1beta1().BaseModels(task.BaseModel.Namespace).Update(ctx, task.BaseModel, metav1.UpdateOptions{})
			require.NoError(t, err)
			copy := task.BaseModel.DeepCopy()
			copy.Namespace, copy.UID, copy.Annotations = "another-team", "copy-uid", nil
			switch scenario {
			case "different source":
				copy.Spec.Storage.StorageUri = ptr("oci://n/ns/b/bucket/o/other")
			case "different policy":
				copy.Spec.Storage.DownloadPolicy = ptr(v1beta1.ReuseIfExists)
			case "different format":
				copy.Spec.ModelFormat.Name = "other"
			case "different model metadata":
				copy.Spec.AdditionalMetadata = map[string]string{"type": "other"}
			case "different selector":
				copy.Spec.Storage.NodeSelector = map[string]string{"pool": "other"}
			case "local borrower":
				copy.Spec.Storage.StorageUri, copy.Spec.Storage.Path = ptr("local://"+path), nil
			case "deleting":
				now := metav1.Now()
				copy.DeletionTimestamp = &now
			case "evicting":
				copy.Annotations = map[string]string{artifactResidencyAnnotation: "Evicted"}
			case "missing UID":
				copy.UID = ""
			case "unrecorded link":
				require.NoError(t, os.Symlink(path, filepath.Join(s.modelRootDir, "unrecorded")))
			case "retained corrupt files":
				require.NoError(t, os.MkdirAll(path, 0o755))
				require.NoError(t, os.WriteFile(filepath.Join(path, "weights"), []byte("wrong"), 0o600))
			}
			createCopy := func() {
				if scenario == "cluster copy" {
					cluster := &v1beta1.ClusterBaseModel{ObjectMeta: copy.ObjectMeta, Spec: copy.Spec}
					cluster.Namespace = ""
					_, err := s.omeClient.OmeV1beta1().ClusterBaseModels().Create(ctx, cluster, metav1.CreateOptions{})
					require.NoError(t, err)
					return
				}
				_, err := s.omeClient.OmeV1beta1().BaseModels(copy.Namespace).Create(ctx, copy, metav1.CreateOptions{})
				require.NoError(t, err)
			}
			if scenario == "during listing" {
				list := store.list
				store.list = func(uri ociobjectstore.ObjectURI) ([]objectstorage.ObjectSummary, error) {
					require.NoError(t, os.MkdirAll(path, 0o755))
					createCopy()
					return list(uri)
				}
			} else {
				createCopy()
			}
			if scenario == "queued Updating" || scenario == "recorded Ready" || scenario == "stale UID" || scenario == "recorded config" || strings.HasPrefix(scenario, "pending") {
				entry := ModelEntry{Name: copy.Name, ModelUID: copy.UID, Status: ModelStatusUpdating}
				switch scenario {
				case "recorded Ready":
					entry.Status = ModelStatusReady
				case "stale UID":
					entry.ModelUID = "old-copy"
				case "recorded config":
					entry.Config = &ModelConfig{}
				case "pending Shared cleanup":
					entry.HfArtifactPendingDeletion = &HfArtifactPendingDeletion{}
				case "pending Direct cleanup":
					entry.DirectArtifactPendingDeletion = &DirectArtifactPendingDeletion{ModelUID: copy.UID, Path: path}
				case "pending Shared download":
					entry.HfArtifactPendingDownload = &HfArtifactPendingDownload{}
				}
				require.NoError(t, s.configMapReconciler.mutateConfigMapWithRetry(ctx, func(cm *corev1.ConfigMap) (bool, error) {
					return writeModelEntry(cm.Data, getModelID(copy, nil), entry)
				}))
			}
			injected := false
			if scenario == "Ready during withdrawal" {
				client := s.kubeClient.(*fake.Clientset)
				client.PrependReactor("patch", "nodes", func(ktesting.Action) (bool, runtime.Object, error) {
					injected = true
					object, err := client.Tracker().Get(corev1.SchemeGroupVersion.WithResource("configmaps"), s.configMapReconciler.namespace, s.configMapReconciler.nodeName)
					require.NoError(t, err)
					cm := object.(*corev1.ConfigMap)
					_, err = writeModelEntry(cm.Data, getModelID(copy, nil), ModelEntry{Name: copy.Name, ModelUID: copy.UID, Status: ModelStatusReady})
					require.NoError(t, err)
					require.NoError(t, client.Tracker().Update(corev1.SchemeGroupVersion.WithResource("configmaps"), cm, cm.Namespace))
					return false, nil, nil
				})
			}
			err = runDirectOCIRestore(s, task, store)
			if scenario == "Ready during withdrawal" {
				require.True(t, injected)
			}
			if scenario == "queued" || scenario == "queued Updating" || scenario == "during listing" || scenario == "cluster copy" || scenario == "different format" || scenario == "different model metadata" {
				require.NoError(t, err)
				require.Equal(t, 1, store.downloads)
				b, err := os.ReadFile(filepath.Join(path, "weights"))
				require.NoError(t, err)
				require.Equal(t, "model", string(b))
				cm, err := s.configMapReconciler.getConfigMap(ctx)
				require.NoError(t, err)
				entry, err := existingModelEntry(cm.Data, getModelID(task.BaseModel, nil))
				require.NoError(t, err)
				require.Equal(t, ModelStatusReady, entry.Status)
				require.Equal(t, "request-1", entry.ArtifactRehydrationID)
			} else {
				require.Error(t, err)
				require.Zero(t, store.downloads)
				if scenario == "retained corrupt files" {
					b, err := os.ReadFile(filepath.Join(path, "weights"))
					require.NoError(t, err)
					require.Equal(t, "wrong", string(b))
				} else {
					require.NoDirExists(t, path)
				}
			}
		})
	}
}

func TestDirectOCIRestoreRetriesWithUnattachedCopy(t *testing.T) {
	for _, scenario := range []string{"queued", "becomes Ready"} {
		t.Run(scenario, func(t *testing.T) {
			copyBecomesReady := scenario == "becomes Ready"
			s, task, store := newDirectOCIRestoreFixture(t)
			s.downloadRetry = 2
			path := *task.BaseModel.Spec.Storage.Path
			require.NoError(t, os.RemoveAll(path))
			copy := task.BaseModel.DeepCopy()
			copy.Namespace, copy.UID, copy.Annotations = "another-team", "copy-uid", nil
			_, err := s.omeClient.OmeV1beta1().BaseModels(copy.Namespace).Create(context.Background(), copy, metav1.CreateOptions{})
			require.NoError(t, err)
			download := store.download
			store.download = func(ctx context.Context, uris []ociobjectstore.ObjectURI, path string) error {
				if store.downloads == 1 {
					require.NoError(t, os.WriteFile(filepath.Join(path, "weights"), []byte("partial"), 0o600))
					if copyBecomesReady {
						require.NoError(t, s.configMapReconciler.mutateConfigMapWithRetry(ctx, func(cm *corev1.ConfigMap) (bool, error) {
							return writeModelEntry(cm.Data, getModelID(copy, nil), ModelEntry{Name: copy.Name, ModelUID: copy.UID, Status: ModelStatusReady})
						}))
					}
					return errors.New("injected interrupted transfer")
				}
				return download(ctx, uris, path)
			}
			err = runDirectOCIRestore(s, task, store)
			if copyBecomesReady {
				require.Error(t, err)
				require.Equal(t, 1, store.downloads)
				b, err := os.ReadFile(filepath.Join(path, "weights"))
				require.NoError(t, err)
				require.Equal(t, "partial", string(b))
				return
			}
			require.NoError(t, err)
			require.Equal(t, 2, store.downloads)
			cm, err := s.configMapReconciler.getConfigMap(context.Background())
			require.NoError(t, err)
			entry, err := existingModelEntry(cm.Data, getModelID(task.BaseModel, nil))
			require.NoError(t, err)
			require.Equal(t, ModelStatusReady, entry.Status)
			require.Equal(t, "request-1", entry.ArtifactRehydrationID)
			// A new attempt cannot inherit proof from a released path lock.
			ctx := s.artifactRestoreContext(context.Background(), task)
			require.NoError(t, s.prepareDirectRestore(ctx, task, path, false))
			require.Error(t, s.checkDirectEvictionUsers(ctx, getModelID(task.BaseModel, nil), path))
		})
	}
}

func TestDirectOCIRestoreRequiresCopyFileCoverage(t *testing.T) {
	for _, scenario := range []string{"same subset", "different format", "different type", "full source"} {
		t.Run(scenario, func(t *testing.T) {
			s, task, _ := newDirectOCIRestoreFixture(t)
			task.BaseModel.Spec.ModelFormat.Name = constants.TensorRTLLM
			copy := task.BaseModel.DeepCopy()
			copy.Namespace, copy.UID, copy.Annotations = "another-team", "copy-uid", nil
			switch scenario {
			case "different format":
				copy.Spec.ModelFormat.Name = "other"
			case "different type":
				copy.Spec.AdditionalMetadata = map[string]string{"type": "training"}
			case "full source":
				task.BaseModel.Spec.ModelFormat.Name = "other"
			}
			require.Equal(t, scenario == "same subset" || scenario == "full source", s.isUnattachedDirectCopy(&GopherTask{BaseModel: copy}, task, nil))
		})
	}
}

func TestDirectOCIFullDownloadDoesNotReuseShapeSubset(t *testing.T) {
	s, task, store := newDirectOCIRestoreFixture(t)
	ctx := context.Background()
	path := *task.BaseModel.Spec.Storage.Path
	require.NoError(t, os.RemoveAll(path))
	task.BaseModel.Spec.ModelFormat.Name = constants.TensorRTLLM
	task.TensorRTLLMShapeFilter = newModelShapeFilter(task.BaseModel.Spec, "H100")
	_, err := s.omeClient.OmeV1beta1().BaseModels(task.BaseModel.Namespace).Update(ctx, task.BaseModel, metav1.UpdateOptions{})
	require.NoError(t, err)
	node, err := s.kubeClient.CoreV1().Nodes().Get(ctx, s.configMapReconciler.nodeName, metav1.GetOptions{})
	require.NoError(t, err)
	node.Labels[constants.NodeInstanceShapeLabel] = "BM.GPU.H100.8"
	_, err = s.kubeClient.CoreV1().Nodes().Update(ctx, node, metav1.UpdateOptions{})
	require.NoError(t, err)
	store.list = func(ociobjectstore.ObjectURI) ([]objectstorage.ObjectSummary, error) {
		return []objectstorage.ObjectSummary{{Name: ptr("model/H100/weights")}, {Name: ptr("model/A100-80G/weights")}}, nil
	}
	require.NoError(t, runDirectOCIRestore(s, task, store))
	require.Equal(t, 1, store.downloads)
	require.NoFileExists(t, filepath.Join(path, "A100-80G/weights"))
	copy := task.BaseModel.DeepCopy()
	copy.Namespace, copy.UID, copy.Annotations = "another-team", "copy-uid", nil
	copy.Spec.AdditionalMetadata = map[string]string{"type": "training"}
	_, err = s.omeClient.OmeV1beta1().BaseModels(copy.Namespace).Create(ctx, copy, metav1.CreateOptions{})
	require.NoError(t, err)
	s.baseModelLister = &mockBaseModelLister{models: []*v1beta1.BaseModel{task.BaseModel, copy}}
	copyTask := &GopherTask{TaskType: Download, BaseModel: copy, TensorRTLLMShapeFilter: newModelShapeFilter(copy.Spec, "H100")}
	require.NoError(t, runDirectOCIRestore(s, copyTask, store))
	require.Equal(t, 2, store.downloads)
	require.FileExists(t, filepath.Join(path, "A100-80G/weights"))
	cm, err := s.configMapReconciler.getConfigMap(ctx)
	require.NoError(t, err)
	entry, err := existingModelEntry(cm.Data, getModelID(copy, nil))
	require.NoError(t, err)
	require.Equal(t, ModelStatusReady, entry.Status)
}

func TestDirectOCIRestoreDefersToNormalWorker(t *testing.T) {
	for _, state := range []string{"healthy", "missing", "corrupt"} {
		t.Run(state, func(t *testing.T) {
			s, task, store := newDirectOCIRestoreFixture(t)
			path := *task.BaseModel.Spec.Storage.Path
			switch state {
			case "missing":
				require.NoError(t, os.RemoveAll(path))
			case "corrupt":
				require.NoError(t, os.WriteFile(filepath.Join(path, "weights"), []byte("wrong"), 0o600))
			}
			calls := 0
			run := func(task *GopherTask, allowDownload bool) error {
				return s.processTaskWithSourceAdapters(task, allowDownload, nil, func(ctx context.Context, uri *ociobjectstore.ObjectURI, path string, task *GopherTask) error {
					calls++
					require.True(t, activeArtifactRestore(ctx, task))
					return s.downloadModelWithStore(ctx, uri, path, task, store)
				})
			}
			s.enqueueTask(task)
			high, ok := s.taskQueue.popHighPriority()
			require.True(t, ok)
			require.Same(t, task, high)
			require.NoError(t, run(high, false))
			require.Zero(t, calls)
			require.Zero(t, store.downloads)
			require.True(t, task.NormalPriorityOnly)
			require.Empty(t, s.taskQueue.high)
			require.Len(t, s.taskQueue.normalDownload, 1)
			cm, err := s.configMapReconciler.getConfigMap(context.Background())
			require.NoError(t, err)
			entry, err := existingModelEntry(cm.Data, getModelID(task.BaseModel, nil))
			require.NoError(t, err)
			require.Empty(t, entry.ArtifactRehydrationID)

			other := task.BaseModel.DeepCopy()
			other.Name, other.UID = "other-model", "other-uid"
			deletion := &GopherTask{TaskType: Delete, BaseModel: other}
			s.enqueueTask(deletion)
			high, ok = s.taskQueue.popHighPriority()
			require.True(t, ok)
			require.Same(t, deletion, high)

			normal, ok := s.taskQueue.popNormal()
			require.True(t, ok)
			require.Same(t, task, normal)
			require.NoError(t, run(normal, true))
			require.Equal(t, 1, calls)
			if state == "healthy" {
				require.Zero(t, store.downloads)
			} else {
				require.Equal(t, 1, store.downloads)
			}
			b, err := os.ReadFile(filepath.Join(path, "weights"))
			require.NoError(t, err)
			require.Equal(t, "model", string(b))
			cm, err = s.configMapReconciler.getConfigMap(context.Background())
			require.NoError(t, err)
			entry, err = existingModelEntry(cm.Data, getModelID(task.BaseModel, nil))
			require.NoError(t, err)
			require.Equal(t, ModelStatusReady, entry.Status)
			require.Equal(t, "request-1", entry.ArtifactRehydrationID)
		})
	}
}

func TestDirectOCIRestoreResumesPersistedPartialDownload(t *testing.T) {
	for _, scenario := range []string{"new attempt", "ConfigMap rebuilt", "restart", "restart Updating", "new request", "changed source", "changed selection", "changed UID", "changed path", "recorded borrower", "borrower restore", "evict"} {
		t.Run(scenario, func(t *testing.T) {
			s, task, store := newDirectOCIRestoreFixture(t)
			s.downloadRetry = 1
			if scenario == "ConfigMap rebuilt" {
				s.configMapReconciler.modelCache = make(map[string]*CacheEntry)
			}
			ctx := context.Background()
			if scenario == "restart" {
				// Scout includes a filter even for ordinary full downloads;
				// background recovery represents that same selection as nil.
				task.TensorRTLLMShapeFilter = newModelShapeFilter(task.BaseModel.Spec, "H100")
			}
			path := *task.BaseModel.Spec.Storage.Path
			require.NoError(t, os.RemoveAll(path))
			copy := task.BaseModel.DeepCopy()
			copy.Namespace, copy.UID, copy.Annotations = "another-team", "copy-uid", nil
			_, err := s.omeClient.OmeV1beta1().BaseModels(copy.Namespace).Create(ctx, copy, metav1.CreateOptions{})
			require.NoError(t, err)
			download := store.download
			store.download = func(context.Context, []ociobjectstore.ObjectURI, string) error {
				require.NoError(t, os.WriteFile(filepath.Join(path, "weights"), []byte("partial"), 0o600))
				return errors.New("interrupted transfer")
			}
			require.ErrorContains(t, runDirectOCIRestore(s, task, store), "interrupted transfer")
			require.Equal(t, 1, store.downloads)
			cm, err := s.configMapReconciler.getConfigMap(ctx)
			require.NoError(t, err)
			var recorded map[string]json.RawMessage
			require.NoError(t, json.Unmarshal([]byte(cm.Data[getModelID(task.BaseModel, nil)]), &recorded))
			require.Contains(t, recorded, "directArtifactRestore")
			if scenario == "evict" {
				require.NoError(t, s.omeClient.OmeV1beta1().BaseModels(copy.Namespace).Delete(ctx, copy.Name, metav1.DeleteOptions{}))
				evict := task.BaseModel.DeepCopy()
				evict.Annotations[artifactResidencyAnnotation] = "Evicted"
				_, err = s.omeClient.OmeV1beta1().BaseModels(evict.Namespace).Update(ctx, evict, metav1.UpdateOptions{})
				require.NoError(t, err)
				require.NoError(t, s.processTask(&GopherTask{TaskType: Evict, BaseModel: evict}))
				cm, err = s.configMapReconciler.getConfigMap(ctx)
				require.NoError(t, err)
				recorded = nil
				require.NoError(t, json.Unmarshal([]byte(cm.Data[getModelID(task.BaseModel, nil)]), &recorded))
				require.NotContains(t, recorded, "directArtifactRestore")
				require.NoDirExists(t, path)
				return
			}
			if scenario == "restart Updating" {
				require.NoError(t, s.configMapReconciler.mutateConfigMapWithRetry(ctx, func(cm *corev1.ConfigMap) (bool, error) {
					entry, err := existingModelEntry(cm.Data, getModelID(task.BaseModel, nil))
					if err != nil {
						return false, err
					}
					entry.Status, entry.ArtifactRehydrationFailed = ModelStatusUpdating, false
					return writeModelEntry(cm.Data, getModelID(task.BaseModel, nil), entry)
				}))
			}
			if scenario == "restart" || scenario == "restart Updating" {
				restarted, _, _ := newDirectOCIRestoreFixture(t)
				restarted.modelRootDir, restarted.kubeClient = s.modelRootDir, s.kubeClient
				restarted.configMapReconciler = NewConfigMapReconciler(s.configMapReconciler.nodeName, s.configMapReconciler.namespace, s.kubeClient, s.logger)
				restarted.nodeLabelReconciler = NewNodeLabelReconciler(s.configMapReconciler.nodeName, s.kubeClient, 1, s.logger)
				WithArtifactEviction(s.omeClient)(restarted)
				s = restarted
			}
			if scenario == "ConfigMap rebuilt" {
				require.NoError(t, s.kubeClient.CoreV1().ConfigMaps(cm.Namespace).Delete(ctx, cm.Name, metav1.DeleteOptions{}))
				s.configMapReconciler.recreateConfigMap(ctx)
			}
			retry := *task
			retry.Sequence = 0
			retry.BaseModel = task.BaseModel.DeepCopy()
			if scenario == "restart" {
				retry.TensorRTLLMShapeFilter = nil
			}
			switch scenario {
			case "new request":
				retry.BaseModel.Annotations[testRestoreAnnotation] = "request-2"
			case "changed source":
				retry.BaseModel.Spec.Storage.StorageUri = ptr("oci://n/ns/b/bucket/o/other")
				copy.Spec.Storage = retry.BaseModel.Spec.Storage.DeepCopy()
			case "changed selection":
				retry.BaseModel.Spec.ModelFormat.Name = constants.TensorRTLLM
				retry.BaseModel.Spec.AdditionalMetadata = map[string]string{"type": "training"}
			case "changed UID":
				retry.BaseModel.UID = "replacement-uid"
			case "changed path":
				retry.BaseModel.Spec.Storage.Path = ptr(path + "-alias")
				require.NoError(t, os.Rename(path, *retry.BaseModel.Spec.Storage.Path))
				path = *retry.BaseModel.Spec.Storage.Path
				copy.Spec.Storage = retry.BaseModel.Spec.Storage.DeepCopy()
			case "recorded borrower", "borrower restore":
				require.NoError(t, s.configMapReconciler.mutateConfigMapWithRetry(ctx, func(cm *corev1.ConfigMap) (bool, error) {
					entry := map[string]any{"name": copy.Name, "modelUID": copy.UID, "status": ModelStatusReady}
					if scenario == "borrower restore" {
						entry["status"], entry["directArtifactRestore"] = ModelStatusUpdating, "another-download"
					}
					b, err := json.Marshal(entry)
					if err != nil {
						return false, err
					}
					cm.Data[getModelID(copy, nil)] = string(b)
					return true, nil
				}))
			}
			_, err = s.omeClient.OmeV1beta1().BaseModels(copy.Namespace).Update(ctx, copy, metav1.UpdateOptions{})
			require.NoError(t, err)
			_, err = s.omeClient.OmeV1beta1().BaseModels(retry.BaseModel.Namespace).Update(ctx, retry.BaseModel, metav1.UpdateOptions{})
			require.NoError(t, err)
			store.download = download
			if scenario == "changed UID" {
				probe := s.artifactRestoreContext(ctx, &retry)
				require.Error(t, s.prepareDirectRestore(probe, &retry, path, false))
				require.Equal(t, 1, store.downloads)
				return
			}
			err = runDirectOCIRestore(s, &retry, store)
			if scenario == "changed source" || scenario == "changed selection" || scenario == "changed path" || scenario == "recorded borrower" || scenario == "borrower restore" {
				require.Error(t, err)
				require.Equal(t, 1, store.downloads)
				b, err := os.ReadFile(filepath.Join(path, "weights"))
				require.NoError(t, err)
				require.Equal(t, "partial", string(b))
				return
			}
			require.NoError(t, err)
			require.Equal(t, 2, store.downloads)
			cm, err = s.configMapReconciler.getConfigMap(ctx)
			require.NoError(t, err)
			entry, err := existingModelEntry(cm.Data, getModelID(retry.BaseModel, nil))
			require.NoError(t, err)
			require.Equal(t, ModelStatusReady, entry.Status)
			require.Equal(t, artifactRehydrationID(&retry), entry.ArtifactRehydrationID)
			// Decode into a fresh map: json.Unmarshal otherwise retains old keys.
			recorded = nil
			require.NoError(t, json.Unmarshal([]byte(cm.Data[getModelID(retry.BaseModel, nil)]), &recorded))
			require.NotContains(t, recorded, "directArtifactRestore")
		})
	}
}

func TestDirectOCIRestoreDoesNotWriteFilesWithoutPersistentRecord(t *testing.T) {
	s, task, store := newDirectOCIRestoreFixture(t)
	path := *task.BaseModel.Spec.Storage.Path
	require.NoError(t, os.RemoveAll(path))
	s.kubeClient.(*fake.Clientset).PrependReactor("update", "configmaps", func(ktesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("restore record write failed")
	})
	require.ErrorContains(t, runDirectOCIRestore(s, task, store), "restore record write failed")
	require.Zero(t, store.downloads)
	require.NoDirExists(t, path)
}
