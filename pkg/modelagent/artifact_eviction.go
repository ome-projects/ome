package modelagent

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	omeclient "sigs.k8s.io/ome/pkg/client/clientset/versioned"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/utils/storage"
)

const artifactResidencyAnnotation = "ome.io/artifact-residency"

// WithArtifactEviction enables live model intent checks for artifact operations.
// Node names must identify a single Node instance and must not be reused.
func WithArtifactEviction(client omeclient.Interface) GopherOption {
	return func(s *Gopher) {
		s.omeClient = client
		s.configMapReconciler.artifactModelClient = client
	}
}

func artifactEvictionRequested(task *GopherTask) bool {
	if task.BaseModel != nil {
		return task.BaseModel.Annotations[artifactResidencyAnnotation] == string(ModelStatusEvicted)
	}
	return task.ClusterBaseModel != nil && task.ClusterBaseModel.Annotations[artifactResidencyAnnotation] == string(ModelStatusEvicted)
}

// Source eligibility is independent of Direct or Shared task routing.
func hasEvictableArtifactSource(task *GopherTask) bool {
	spec := taskModelSpec(task)
	if spec.Storage == nil || spec.Storage.StorageUri == nil {
		return false
	}
	kind, err := storage.GetStorageType(*spec.Storage.StorageUri)
	return err == nil && (kind == storage.StorageTypeOCI || kind == storage.StorageTypeHuggingFace)
}

func liveArtifactModel(ctx context.Context, client omeclient.Interface, expected *GopherTask) (*GopherTask, error) {
	if client == nil {
		return nil, fmt.Errorf("live model client is required for artifact residency")
	}
	task := &GopherTask{}
	var err error
	if expected.ClusterBaseModel != nil {
		task.ClusterBaseModel, err = client.OmeV1beta1().ClusterBaseModels().Get(ctx, expected.ClusterBaseModel.Name, metav1.GetOptions{})
	} else if expected.BaseModel != nil {
		task.BaseModel, err = client.OmeV1beta1().BaseModels(expected.BaseModel.Namespace).Get(ctx, expected.BaseModel.Name, metav1.GetOptions{})
	} else {
		return nil, fmt.Errorf("artifact task has no model")
	}
	return task, err
}

// Check actual publication and task entry, including tasks queued before the
// annotation event. The informer snapshot alone cannot authorize Ready.
func (s *Gopher) validateArtifactDownload(ctx context.Context, task *GopherTask) error {
	return s.validateArtifactDownloadWithUIDFence(ctx, task, true)
}

// Cleanup may precede the verified receipt handoff from an old cache owner.
// All live request checks still apply; ordinary progress also requires the UID fence.
func (s *Gopher) validateArtifactDownloadWithUIDFence(ctx context.Context, task *GopherTask, requireUIDFence bool) error {
	return s.validateArtifactDownloadOnNode(ctx, task, requireUIDFence, nil)
}

// Reuse a Node already read by this operation; independent checks fetch their own.
func (s *Gopher) validateArtifactDownloadOnNode(ctx context.Context, task *GopherTask, requireUIDFence bool, node *corev1.Node) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.omeClient == nil {
		if artifactRehydrationID(task) != "" {
			return fmt.Errorf("live model client is required for artifact restoration")
		}
		return nil
	}
	current, err := liveArtifactModel(ctx, s.omeClient, task)
	if err != nil {
		return err
	}
	if getModelUID(current) != getModelUID(task) || artifactEvictionRequested(current) || isModelResourceDeleting(current.BaseModel, current.ClusterBaseModel) {
		return fmt.Errorf("model is evicted, deleting, or replaced; artifact publication is blocked")
	}
	request := artifactRehydrationID(task)
	if request != artifactRehydrationID(current) {
		return fmt.Errorf("artifact restoration request changed")
	}
	if request == "" {
		return nil
	}
	if getModelUID(task) == "" || requireUIDFence && s.configMapReconciler.isModelMutationBlocked(getModelID(task.BaseModel, task.ClusterBaseModel), types.UID(getModelUID(task))) {
		return fmt.Errorf("artifact restoration model UID is absent or superseded")
	}
	if s.kubeClient == nil {
		return fmt.Errorf("Kubernetes client is required for artifact restoration")
	}
	if node == nil {
		node, err = s.kubeClient.CoreV1().Nodes().Get(ctx, s.configMapReconciler.nodeName, metav1.GetOptions{})
		if err != nil {
			return err
		}
	}
	if node.DeletionTimestamp != nil || !(&Scout{nodeInfo: node, logger: s.logger}).shouldDownloadModel(taskModelSpec(current).Storage) {
		return fmt.Errorf("artifact restoration Node eligibility changed")
	}
	if !reflect.DeepEqual(downloadOverrideInputsFromSpec(taskModelSpec(task)), downloadOverrideInputsFromSpec(taskModelSpec(current))) {
		return &artifactRestoreSnapshotChanged{current: current, node: node}
	}
	var expectedMeta, currentMeta *metav1.ObjectMeta
	if task.BaseModel != nil {
		expectedMeta, currentMeta = &task.BaseModel.ObjectMeta, &current.BaseModel.ObjectMeta
	} else {
		expectedMeta, currentMeta = &task.ClusterBaseModel.ObjectMeta, &current.ClusterBaseModel.ObjectMeta
	}
	if !reflect.DeepEqual(expectedMeta.Labels, currentMeta.Labels) || !sameRestoreAnnotations(expectedMeta.Annotations, currentMeta.Annotations) {
		return &artifactRestoreSnapshotChanged{current: current, node: node}
	}

	// Status callbacks reconstruct model-only tasks. Keep the source subset
	// pinned to this attempt when those callbacks run under its restore guard.
	shapeTask := task
	if guard, _ := ctx.Value(artifactRestoreGuardKey{}).(*artifactRestoreGuard); guard != nil && getModelUID(guard.task) == getModelUID(task) {
		shapeTask = guard.task
	}
	if isDirectOCIRestoreEligible(shapeTask) && (shapeTask.TaskType == Download || shapeTask.TaskType == DownloadOverride) {
		filter, err := ociRestoreShapeFilter(shapeTask, node)
		if err != nil {
			return err
		}
		if filter != nil && !reflect.DeepEqual(filter, shapeTask.TensorRTLLMShapeFilter) {
			return fmt.Errorf("OCI restoration node shape filter is absent or changed")
		}
	}
	return nil
}

// The restore request ID is checked separately. Keep the residency intent, HF
// identity and repair signals pinned while other annotations can change.
func sameRestoreAnnotations(expected, current map[string]string) bool {
	return expected[artifactResidencyAnnotation] == current[artifactResidencyAnnotation] &&
		expected[hfModelIDAnnotationKey] == current[hfModelIDAnnotationKey] &&
		expected[hfSHAAnnotationKey] == current[hfSHAAnnotationKey] &&
		maps.Equal(repairAnnotations(expected), repairAnnotations(current))
}

// Shared repair/recovery and cache reconstruction also publish child Ready
// through ConfigMap CAS, independently of the dispatcher completion path.
func (c *ConfigMapReconciler) validateArtifactReadyEntries(ctx context.Context, before, after map[string]string, modelID string) error {
	if c.artifactModelClient == nil {
		return nil
	}
	var models map[string]*GopherTask
	for key, raw := range after {
		if before[key] == raw || isHfArtifactConfigMapKey(key) {
			continue
		}
		var entry ModelEntry
		if json.Unmarshal([]byte(raw), &entry) != nil || entry.Status != ModelStatusReady {
			continue
		}
		if models == nil {
			var err error
			models, err = liveArtifactModels(ctx, c.artifactModelClient)
			if err != nil {
				return err
			}
		}
		current := models[key]
		requestUnproven := false
		if current != nil && activeArtifactRestore(ctx, current) {
			guard, _ := ctx.Value(artifactRestoreGuardKey{}).(*artifactRestoreGuard)
			requestUnproven = guard == nil || !guard.validated || getModelID(guard.task.BaseModel, guard.task.ClusterBaseModel) != key || entry.ModelUID != types.UID(getModelUID(current)) || entry.ArtifactRehydrationID != artifactRehydrationID(current)
		}
		if requestUnproven || current == nil || artifactEvictionRequested(current) || isModelResourceDeleting(current.BaseModel, current.ClusterBaseModel) {
			if key == modelID && !requestUnproven {
				return fmt.Errorf("model %s cannot publish Ready while evicted, deleting, or absent", key)
			}
			// Cache restoration and sibling repair must not republish Ready or
			// prevent unrelated cleanup from making progress.
			entry.Status, entry.Progress = ModelStatusUpdating, nil
			if _, err := writeModelEntry(after, key, entry); err != nil {
				return err
			}
		}
	}
	return nil
}

// Carries this task's cleanup checks into ConfigMap updates, so each retry
// rechecks live intent, Model identity, and Node existence.
type artifactCleanupGuard struct {
	gopher        *Gopher
	task          *GopherTask
	directReceipt *DirectArtifactPendingDeletion
}
type artifactCleanupGuardKey struct{}

func validateArtifactCleanup(ctx context.Context) error {
	guard, _ := ctx.Value(artifactCleanupGuardKey{}).(*artifactCleanupGuard)
	if guard == nil {
		return nil
	}
	if err := guard.validate(ctx); err != nil {
		return err
	}
	cm, err := guard.gopher.configMapReconciler.getConfigMap(ctx)
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	key := getModelID(guard.task.BaseModel, guard.task.ClusterBaseModel)
	if _, found := cm.Data[key]; !found {
		return nil
	}
	entry, err := existingModelEntry(cm.Data, key)
	if err != nil {
		return err
	}
	if entry.DirectArtifactPendingDeletion != nil && (entry.HfArtifactKey != "" || entry.HfArtifactPendingDeletion != nil || entry.HfArtifactPendingDownload != nil) {
		return fmt.Errorf("model has conflicting Direct and Shared cleanup ownership")
	}
	return nil
}

func (g *artifactCleanupGuard) validate(ctx context.Context) error {
	return g.validateOnNode(ctx, nil)
}

func (g *artifactCleanupGuard) validateOnNode(ctx context.Context, node *corev1.Node) error {
	s, task := g.gopher, g.task
	if err := ctx.Err(); err != nil {
		return err
	}
	// Pending cleanup resumed by a restore follows that request's live checks.
	if (task.TaskType == Download || task.TaskType == DownloadOverride) && artifactRehydrationID(task) != "" {
		return s.validateArtifactDownloadOnNode(ctx, task, true, node)
	}
	current, err := liveArtifactModel(ctx, s.omeClient, task)
	if apierrors.IsNotFound(err) && task.TaskType == Delete {
		current, err = nil, nil
	}
	if err != nil {
		return err
	}
	if getModelUID(task) == "" || current != nil && getModelUID(task) != getModelUID(current) {
		return fmt.Errorf("eviction model UID or intent changed")
	}
	if task.TaskType == Evict && (!artifactEvictionRequested(current) || isModelResourceDeleting(current.BaseModel, current.ClusterBaseModel)) {
		return fmt.Errorf("eviction model UID or intent changed")
	}
	if task.TaskType == Evict && !hasEvictableArtifactSource(current) {
		return fmt.Errorf("artifact eviction requires a current Hugging Face or OCI source")
	}
	if task.TaskType != Delete && s.configMapReconciler.isModelMutationBlocked(getModelID(task.BaseModel, task.ClusterBaseModel), types.UID(getModelUID(task))) {
		return fmt.Errorf("eviction model UID is superseded in node state")
	}
	if task.TaskType == Download || task.TaskType == DownloadOverride {
		if err := s.validateArtifactDownloadOnNode(ctx, task, true, node); err != nil {
			return err
		}
	}
	if current != nil && !reflect.DeepEqual(downloadOverrideInputsFromSpec(taskModelSpec(task)), downloadOverrideInputsFromSpec(taskModelSpec(current))) {
		return fmt.Errorf("eviction source or download inputs changed")
	}
	if current != nil && task.BaseModel != nil {
		if !reflect.DeepEqual(task.BaseModel.Labels, current.BaseModel.Labels) || !reflect.DeepEqual(task.BaseModel.Annotations, current.BaseModel.Annotations) {
			return fmt.Errorf("eviction model metadata changed")
		}
	} else if current != nil && (!reflect.DeepEqual(task.ClusterBaseModel.Labels, current.ClusterBaseModel.Labels) || !reflect.DeepEqual(task.ClusterBaseModel.Annotations, current.ClusterBaseModel.Annotations)) {
		return fmt.Errorf("eviction model metadata changed")
	}
	if s.kubeClient == nil {
		return fmt.Errorf("Kubernetes client is required for eviction")
	}
	if node == nil {
		node, err = s.kubeClient.CoreV1().Nodes().Get(ctx, s.configMapReconciler.nodeName, metav1.GetOptions{})
		if err != nil {
			return err
		}
	}
	if node.DeletionTimestamp != nil {
		return fmt.Errorf("eviction Node is deleting")
	}
	if task.TaskType == Evict && !(&Scout{nodeInfo: node, logger: s.logger}).shouldDownloadModel(taskModelSpec(current).Storage) {
		return fmt.Errorf("eviction Node eligibility changed")
	}
	return nil
}

func (g *artifactCleanupGuard) withdrawReady(ctx context.Context) error {
	s := g.gopher
	if s.kubeClient == nil {
		return fmt.Errorf("Kubernetes client is required for eviction")
	}
	s.configMapMutex.Lock()
	defer s.configMapMutex.Unlock()
	key, err := getModelLabelKey(&NodeLabelOp{BaseModel: g.task.BaseModel, ClusterBaseModel: g.task.ClusterBaseModel})
	if err != nil {
		return err
	}
	err = retry.RetryOnConflict(retry.DefaultRetry, func() error {
		node, err := s.kubeClient.CoreV1().Nodes().Get(ctx, s.configMapReconciler.nodeName, metav1.GetOptions{})
		if err != nil {
			return err
		}
		if err := g.validateOnNode(ctx, node); err != nil {
			return err
		}
		if _, present := node.Labels[key]; !present {
			return nil
		}
		patch, err := json.Marshal([]patchStringValue{
			{Op: "test", Path: "/metadata/resourceVersion", Value: node.ResourceVersion},
			{Op: "remove", Path: "/metadata/labels/" + strings.ReplaceAll(key, "/", "~1")},
		})
		if err != nil {
			return err
		}
		_, err = s.kubeClient.CoreV1().Nodes().Patch(ctx, node.Name, types.JSONPatchType, patch, metav1.PatchOptions{})
		if apierrors.IsInvalid(err) {
			// A JSON Patch test failure is reported as 422, not Conflict.
			// Only a confirmed concurrent version change permits a retry.
			current, lookupErr := s.kubeClient.CoreV1().Nodes().Get(ctx, node.Name, metav1.GetOptions{})
			if lookupErr != nil {
				return lookupErr
			}
			if current.ResourceVersion != node.ResourceVersion {
				return apierrors.NewConflict(corev1.Resource("nodes"), node.Name, err)
			}
		}
		return err // Missing Node and rejected patches are never success.
	})
	if err != nil {
		return err
	}
	return nil
}

// Returns true when a retry was queued and the caller must keep the delete barrier.
func (s *Gopher) processArtifactEviction(ctx context.Context, task *GopherTask) (bool, error) {
	guard := &artifactCleanupGuard{gopher: s, task: task}
	ctx = context.WithValue(ctx, artifactCleanupGuardKey{}, guard)
	if err := guard.validate(ctx); err != nil {
		return false, err
	}
	h := s.sharedHfArtifactHandler()
	key := getModelID(task.BaseModel, task.ClusterBaseModel)
	cm, err := s.configMapReconciler.getConfigMapForRecovery(ctx)
	if apierrors.IsNotFound(err) {
		cm, err = s.configMapReconciler.getConfigMapForHfArtifactCleanup(ctx)
	}
	if err != nil {
		return false, err
	}
	if empty, err := unmaterializedArtifactEntry(cm.Data, key, types.UID(getModelUID(task))); err != nil {
		return false, err
	} else if empty {
		return s.evictUnmaterializedArtifact(ctx, guard)
	}
	entry, err := existingModelEntry(cm.Data, key)
	if err != nil {
		return false, err
	}
	if entry.DirectArtifactPendingDeletion != nil && (entry.HfArtifactKey != "" || entry.HfArtifactPendingDeletion != nil || entry.HfArtifactPendingDownload != nil) {
		return false, fmt.Errorf("model has conflicting Direct and Shared cleanup ownership")
	}
	// A download can fail before its Shared reference is attached. Convert its
	// intent using the same locked transition as Delete, then use Shared cleanup.
	if pending := entry.HfArtifactPendingDownload; pending != nil {
		uid := types.UID(getModelUID(task))
		if pending.ModelUID != uid {
			return false, fmt.Errorf("eviction pending download belongs to another model UID")
		}
		receipt := pending.deletionReceipt()
		input := s.hfArtifactInputForChild(task, receipt.parentForChild(key))
		unlock, acquired, err := h.tryArtifactOperation(ctx, input)
		if err != nil {
			return false, err
		}
		if !acquired {
			err := s.requeueTaskOnWait(task, gopherTaskWait)
			return err == nil, err
		}
		err = h.repository.beginPendingDownloadDeletion(ctx, key, uid, *pending, nil)
		unlock()
		if err != nil {
			return false, err
		}
		entry.HfArtifactPendingDownload, entry.HfArtifactPendingDeletion = nil, &receipt
	}
	if entry.Status == ModelStatusEvicted && entry.ModelUID == types.UID(getModelUID(task)) && entry.HfArtifactKey == "" && entry.HfArtifactPendingDeletion == nil && entry.HfArtifactPendingDownload == nil && entry.DirectArtifactPendingDeletion == nil {
		return false, guard.withdrawReady(ctx)
	}
	parent, found, err := h.repository.GetParentForChild(ctx, key)
	if err != nil {
		return false, err
	}
	if !found {
		return s.processDirectEviction(ctx, guard, entry)
	}
	input := s.hfArtifactInputForChild(task, parent)
	if pending := entry.HfArtifactPendingDeletion; pending != nil && pending.ModelUID != input.ChildModelUID {
		return false, fmt.Errorf("eviction pending cleanup belongs to another model UID")
	}
	// Shared eviction also takes the path lock used by Direct writers: a Direct
	// task may target this same parent directory. Hold it through cleanup and
	// acknowledgement so deletion cannot race that writer. This does not replace
	// the Shared artifact locks acquired below by handleDelete.
	acquired, err := s.tryLockDirectModelPath(ctx, parent.LocalPath)
	if err != nil {
		return false, err
	}
	if !acquired {
		err := s.requeueTaskOnWait(task, gopherTaskWait)
		return err == nil, err
	}
	if err := s.hfArtifactStartup.recoverParentAtPath(ctx, parent.Key, parent.LocalPath); err != nil {
		err := s.requeueHfArtifactTask(task, newHfArtifactRetryResult(parent.Key, err))
		return err == nil, err
	}
	input.beforeDelete = func(ctx context.Context) error {
		if err := guard.withdrawReady(ctx); err != nil {
			return err
		}
		return s.configMapReconciler.ReconcileModelStatus(ctx, &ConfigMapStatusOp{BaseModel: task.BaseModel, ClusterBaseModel: task.ClusterBaseModel, ModelStatus: ModelStatusUpdating})
	}
	input.pathUsers = func(ctx context.Context, target string) (bool, error) {
		return s.sharedArtifactPathUsers(ctx, input, target, false)
	}
	input.completeDeletion = func(ctx context.Context, expected HfArtifactPendingDeletion) error {
		return h.repository.configMaps.mutateConfigMapWithRetry(ctx, func(cm *corev1.ConfigMap) (bool, error) {
			child, err := existingModelEntry(cm.Data, key)
			if err != nil {
				return false, err
			}
			if child.DirectArtifactPendingDeletion != nil || child.HfArtifactPendingDownload != nil || child.HfArtifactKey != "" || child.HfArtifactPendingDeletion == nil || *child.HfArtifactPendingDeletion != expected {
				return false, fmt.Errorf("eviction cleanup receipt changed")
			}
			child.HfArtifactPendingDeletion = nil
			child.Status, child.Progress, child.ModelUID = ModelStatusEvicted, nil, expected.ModelUID
			if child.Config != nil {
				child.Config.Artifact = Artifact{}
			}
			return writeModelEntry(cm.Data, key, child)
		})
	}
	result, err := h.handleDelete(ctx, input)
	if err != nil {
		return false, err
	}
	if result.Outcome == hfArtifactTaskRetry {
		err := s.requeueHfArtifactTask(task, result)
		return err == nil, err
	}
	return false, nil
}

// Combine live source paths with persisted ownership, including old paths in
// cleanup receipts. Canonicalize spelling but retain the leaf symlink itself.
func (s *Gopher) sharedArtifactPathUsers(ctx context.Context, input hfArtifactTaskInput, target string, repair bool) (bool, error) {
	return s.artifactPathUsers(ctx, input.ChildModelKey, input.ChildModelPath, input.ModelStoreRoot, target, &input.Parent, repair)
}

// A nil parent checks Direct ownership; Shared callers supply their persisted
// parent so its own relationship is excluded from borrower detection.
func (s *Gopher) artifactPathUsers(ctx context.Context, childKey, childPath, modelRoot, target string, sharedParent *HfArtifactEntry, repair bool) (bool, error) {
	input := hfArtifactTaskInput{ChildModelKey: childKey, ChildModelPath: childPath, ModelStoreRoot: modelRoot}
	if sharedParent != nil {
		input.Parent = *sharedParent
	}
	if err := validateArtifactRestore(ctx); err != nil {
		return false, err
	}
	if err := validateArtifactCleanup(ctx); err != nil {
		return false, err
	}
	root, err := canonicalHfArtifactStoreRoot(input.ModelStoreRoot)
	if err != nil {
		return false, err
	}
	target, err = hfArtifactPathInRoot(target, input.ModelStoreRoot, root)
	if err != nil {
		return false, err
	}
	protectedPaths := []string{target}
	matches := func(path string) (bool, error) {
		if path == "" {
			return false, nil
		}
		path, err := filepath.Abs(path)
		if err != nil {
			return false, err
		}
		// Resolve ancestor aliases, including Local paths via an existing
		// Shared child; also compare the un-followed leaf for child unlink.
		paths := []string{filepath.Clean(path)}
		if resolved, err := filepath.EvalSymlinks(path); err == nil {
			paths = append(paths, resolved)
		} else if !os.IsNotExist(err) {
			return false, err
		}
		if linked, err := readChildSymlinkTarget(path); err == nil {
			paths = append(paths, linked)
		}
		if canonical, err := hfArtifactPathInRoot(path, input.ModelStoreRoot, root); err == nil {
			paths = append(paths, canonical)
		}
		for _, path := range paths {
			for _, protected := range protectedPaths {
				if hfArtifactInputPathWithin(protected, path) || hfArtifactInputPathWithin(path, protected) {
					return true, nil
				}
			}
		}
		return false, nil
	}
	modelUses := func(spec v1beta1.BaseModelSpec) (bool, error) {
		if spec.Storage == nil || spec.Storage.StorageUri == nil {
			return false, nil
		}
		path := getDestPath(&spec, s.modelRootDir)
		if (spec.Storage.Path == nil || *spec.Storage.Path == "") && strings.HasPrefix(*spec.Storage.StorageUri, storage.LocalStoragePrefix) {
			local, err := storage.ParseLocalStorageURI(*spec.Storage.StorageUri)
			if err != nil {
				return false, err
			}
			path = local.Path
		}
		return matches(path)
	}
	models, err := liveArtifactModels(ctx, s.omeClient)
	if err != nil {
		return false, err
	}
	cm, err := s.configMapReconciler.getConfigMap(ctx)
	if err != nil {
		return false, err
	}
	// Only matching managed siblings are excluded: repair withdraws their Ready
	// status before replacing files. Other path users still block repair.
	repairChildren := make(map[string]bool)
	ignoredLinks := []string{input.ChildModelPath}
	if repair {
		protectedChildren := []string{input.ChildModelPath}
		if raw, found := cm.Data[input.Parent.Key]; found {
			parent, err := decodeHfArtifactEntry(input.Parent.Key, raw)
			if err != nil {
				return false, err
			}
			if parent.LocalPath != input.Parent.LocalPath {
				return false, fmt.Errorf("Shared repair parent path changed")
			}
			for key, path := range parent.Children {
				protectedChildren = append(protectedChildren, path)
				model := models[key]
				if model == nil || key == input.ChildModelKey {
					continue
				}
				entry, err := existingModelEntry(cm.Data, key)
				if err != nil {
					return false, err
				}
				if entry.HfArtifactKey != parent.Key || entry.ModelUID == "" || entry.ModelUID != types.UID(getModelUID(model)) || entry.HfArtifactPendingDeletion != nil || isModelResourceDeleting(model.BaseModel, model.ClusterBaseModel) {
					continue
				}
				compatible, err := s.sharedRepairSiblingMatches(ctx, model, parent, path)
				if err != nil {
					return false, err
				}
				if !compatible {
					continue
				}
				repairChildren[key] = true
				ignoredLinks = append(ignoredLinks, path)
			}
		}
		// Borrowers can name missing descendants through managed links. Full
		// symlink resolution cannot prove that use, so retain both spellings
		// of every tracked child for the live and persisted path comparisons.
		for _, path := range protectedChildren {
			canonical, err := hfArtifactPathInRoot(path, input.ModelStoreRoot, root)
			if err != nil {
				return false, err
			}
			protectedPaths = append(protectedPaths, filepath.Clean(path), canonical)
		}
	}
	guard, _ := ctx.Value(artifactRestoreGuardKey{}).(*artifactRestoreGuard)
	parentPath, parentPathErr := hfArtifactPathInRoot(input.Parent.LocalPath, input.ModelStoreRoot, root)
	freshDownload := parentPathErr == nil && repair && guard != nil && guard.freshSharedDownload &&
		getModelID(guard.task.BaseModel, guard.task.ClusterBaseModel) == input.ChildModelKey && target == parentPath
	freshDirectDownload := sharedParent == nil && guard != nil && guard.freshDirectDownload &&
		getModelID(guard.task.BaseModel, guard.task.ClusterBaseModel) == childKey && target == childPath
	for key, model := range models {
		if key == input.ChildModelKey || repairChildren[key] {
			continue
		}
		if freshDownload && s.isUnattachedSharedCopy(model, guard.task, input, cm.Data) {
			continue
		}
		if freshDirectDownload && s.isUnattachedDirectCopy(model, guard.task, cm.Data) {
			continue
		}
		if used, err := modelUses(taskModelSpec(model)); used || err != nil {
			return used, err
		}
	}
	for key, raw := range cm.Data {
		if key == input.ChildModelKey || repairChildren[key] {
			continue
		}
		var paths []string
		if isHfArtifactConfigMapKey(key) {
			parent, err := decodeHfArtifactEntry(key, raw)
			if err != nil {
				return false, err
			}
			if key != input.Parent.Key {
				paths = append(paths, parent.LocalPath)
			}
			for child, path := range parent.Children {
				if child != input.ChildModelKey && !repairChildren[child] {
					paths = append(paths, path)
				}
			}
		} else {
			entry, err := existingModelEntry(cm.Data, key)
			if err != nil {
				return false, err
			}
			if pending := entry.HfArtifactPendingDeletion; pending != nil {
				paths = append(paths, pending.ChildPath, pending.ParentPath)
			}
			if pending := entry.DirectArtifactPendingDeletion; pending != nil {
				paths = append(paths, pending.Path)
			}
			if entry.Config != nil {
				for _, path := range entry.Config.Artifact.ParentPath {
					paths = append(paths, path)
				}
				paths = append(paths, entry.Config.Artifact.ChildrenPaths...)
			}
		}
		for _, path := range paths {
			if used, err := matches(path); used || err != nil {
				return used, err
			}
		}
	}
	if repair && !freshDownload {
		return (hfArtifactFiles{}).HasChildren(target, input.ModelStoreRoot, ignoredLinks...)
	}
	return false, nil
}

// Match a tracked sibling to this parent without changing ownership or files.
func (s *Gopher) sharedRepairSiblingMatches(ctx context.Context, model *GopherTask, parent HfArtifactEntry, path string) (bool, error) {
	probe := *model
	probe.TaskType = Download
	candidate, eligible, err := newHfArtifactTaskInputForOCI(&probe, taskModelSpec(model).Storage, s.modelRootDir)
	if err != nil {
		return false, err
	}
	if !eligible && isDirectHfReuseEligible(&probe, taskModelSpec(model).Storage) {
		components, err := storage.ParseHuggingFaceStorageURI(*taskModelSpec(model).Storage.StorageUri)
		if err != nil {
			return false, err
		}
		// The caller verified this child's UID and recorded parent membership.
		// Build its identity from that immutable parent, not a moving URI ref.
		// Still reject an explicit different commit or incompatible current source.
		guard, _ := ctx.Value(artifactRestoreGuardKey{}).(*artifactRestoreGuard)
		sameRevision := strings.EqualFold(components.Branch, parent.Identity.CommitSHA)
		if !isValidHfCommitSHA(components.Branch) && guard != nil {
			ownerStorage := taskModelSpec(guard.task).Storage
			if ownerStorage != nil && ownerStorage.StorageUri != nil {
				owner, parseErr := storage.ParseHuggingFaceStorageURI(*ownerStorage.StorageUri)
				sameRevision = parseErr == nil && components.ModelID == owner.ModelID && components.Branch == owner.Branch
			}
		}
		if components.ModelID == parent.Identity.ModelID && sameRevision {
			candidate, eligible, err = newHfArtifactTaskInput(&probe, taskModelSpec(model).Storage, s.modelRootDir, parent.Identity)
			if err != nil {
				return false, err
			}
		}
	}
	return eligible && candidate.Parent.Key == parent.Key && candidate.ChildModelPath == path, nil
}

// Only a compatible, unattached copy can share an initial download's proof.
// Persisted receipts and artifact paths are still checked by the caller.
func (s *Gopher) isUnattachedSharedCopy(model, owner *GopherTask, input hfArtifactTaskInput, data map[string]string) bool {
	if getModelUID(model) == "" || isModelResourceDeleting(model.BaseModel, model.ClusterBaseModel) || artifactEvictionRequested(model) {
		return false
	}
	spec := taskModelSpec(model)
	if !sameModelStoragePath(taskModelSpec(owner).Storage, spec.Storage, input.ModelStoreRoot, input.ChildModelPath) {
		return false
	}
	probe := *model
	probe.TaskType = Download
	candidate, eligible, err := newHfArtifactTaskInputForOCI(&probe, spec.Storage, input.ModelStoreRoot)
	if err == nil && !eligible && isDirectHfReuseEligible(&probe, spec.Storage) && spec.ModelFormat.Name != constants.TensorRTLLM {
		candidate, eligible, err = newHfArtifactTaskInput(&probe, spec.Storage, input.ModelStoreRoot, input.Parent.Identity)
	}
	if err != nil || !eligible || candidate.Parent.Key != input.Parent.Key || candidate.ChildModelPath != input.ChildModelPath {
		return false
	}
	key := getModelID(model.BaseModel, model.ClusterBaseModel)
	if _, exists := data[key]; !exists {
		return true
	}
	entry, err := existingModelEntry(data, key)
	return err == nil && entry.Status == ModelStatusUpdating && entry.Config == nil && entry.Progress == nil &&
		entry.HfArtifactKey == "" && entry.HfArtifactPendingDeletion == nil && entry.HfArtifactPendingDownload == nil &&
		entry.DirectArtifactRestore == "" && (entry.ModelUID == "" || entry.ModelUID == types.UID(getModelUID(model)))
}

// Keys can contain truncated names and namespaces. Resolve key-only ownership
// from current objects using the forward key function, never reverse a key.
func liveArtifactModels(ctx context.Context, client omeclient.Interface) (map[string]*GopherTask, error) {
	models, err := client.OmeV1beta1().BaseModels("").List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, err
	}
	clusters, err := client.OmeV1beta1().ClusterBaseModels().List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, err
	}
	result := make(map[string]*GopherTask, len(models.Items)+len(clusters.Items))
	for i := range models.Items {
		model := &models.Items[i]
		result[getModelID(model, nil)] = &GopherTask{BaseModel: model}
	}
	for i := range clusters.Items {
		model := &clusters.Items[i]
		result[getModelID(nil, model)] = &GopherTask{ClusterBaseModel: model}
	}
	return result, nil
}
