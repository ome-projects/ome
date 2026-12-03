package pvc

import (
	"context"
	stderrors "errors"
	"fmt"
	"reflect"
	"testing"

	"github.com/go-logr/logr/funcr"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

func TestEnsureMetadataJobRBAC_CreatesSAAndOMENamespaceRoleBinding(t *testing.T) {
	c := fakeclient.New(t)

	ctx := context.Background()
	const ns = "playground"
	const sa = "ome-model-metadata"

	if err := ensureMetadataJobRBAC(ctx, c, logf.Log, ns, sa, sa); err != nil {
		t.Fatalf("ensureMetadataJobRBAC: %v", err)
	}

	gotSA := &corev1.ServiceAccount{}
	if err := c.Get(ctx, types.NamespacedName{Name: sa, Namespace: ns}, gotSA); err != nil {
		t.Fatalf("expected SA %s/%s to be created, got: %v", ns, sa, err)
	}
	if gotSA.Labels["app.kubernetes.io/component"] != metadataJobRBACComponent {
		t.Errorf("SA missing component label, got labels %v", gotSA.Labels)
	}

	rbName := metadataJobOMENamespaceRoleBindingName(sa, ns)
	gotRB := &rbacv1.RoleBinding{}
	if err := c.Get(ctx, types.NamespacedName{Name: rbName, Namespace: constants.OMENamespace}, gotRB); err != nil {
		t.Fatalf("expected RoleBinding %s/%s to be created, got: %v", constants.OMENamespace, rbName, err)
	}
	if gotRB.RoleRef.Kind != "ClusterRole" || gotRB.RoleRef.Name != sa {
		t.Errorf("RoleRef = %+v, want ClusterRole/%s", gotRB.RoleRef, sa)
	}
	if len(gotRB.Subjects) != 1 || gotRB.Subjects[0].Namespace != ns || gotRB.Subjects[0].Name != sa {
		t.Errorf("Subjects = %+v, want one ServiceAccount %s/%s", gotRB.Subjects, ns, sa)
	}
	if gotRB.Labels[metadataJobSourceNamespaceLabel] != ns {
		t.Errorf("RB missing source-ns label, got %v", gotRB.Labels)
	}
}

func TestEnsureMetadataJobRBAC_NoOpInOMENamespace(t *testing.T) {
	// Chart already provisions the SA, ClusterRole, and ClusterRoleBinding
	// in the OME namespace. The controller must NOT create a duplicate
	// RoleBinding there — it'd collide with the chart-managed objects on
	// upgrade and confuse operators about ownership.
	c := fakeclient.New(t)

	ctx := context.Background()
	if err := ensureMetadataJobRBAC(ctx, c, logf.Log, constants.OMENamespace, "ome-model-metadata", "ome-model-metadata"); err != nil {
		t.Fatalf("ensureMetadataJobRBAC: %v", err)
	}

	// Nothing should have been created.
	sa := &corev1.ServiceAccount{}
	err := c.Get(ctx, types.NamespacedName{Name: "ome-model-metadata", Namespace: constants.OMENamespace}, sa)
	if !errors.IsNotFound(err) {
		t.Errorf("expected no SA created in OME namespace, got %v", err)
	}
	rb := &rbacv1.RoleBinding{}
	rbName := metadataJobOMENamespaceRoleBindingName("ome-model-metadata", constants.OMENamespace)
	err = c.Get(ctx, types.NamespacedName{Name: rbName, Namespace: constants.OMENamespace}, rb)
	if !errors.IsNotFound(err) {
		t.Errorf("expected no RoleBinding created in OME namespace, got %v", err)
	}
}

func TestEnsureMetadataJobRBAC_IdempotentWhenObjectsAlreadyExist(t *testing.T) {
	// Re-reconciles must be safe — second call observes the existing
	// objects via Get and short-circuits without an Update or duplicate
	// Create. Pin this so a future "always patch labels" change doesn't
	// accidentally start writing on every reconcile (causes etcd churn
	// and resourceVersion bumps that fan out to every watch consumer).
	const ns = "playground"
	const sa = "ome-model-metadata"

	preExistingSA := &corev1.ServiceAccount{
		ObjectMeta: metav1.ObjectMeta{Name: sa, Namespace: ns, Labels: map[string]string{"chart-managed": "true"}},
	}
	rbName := metadataJobOMENamespaceRoleBindingName(sa, ns)
	preExistingRB := &rbacv1.RoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: rbName, Namespace: constants.OMENamespace, Labels: map[string]string{"chart-managed": "true"}},
		RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: sa},
		Subjects:   []rbacv1.Subject{{Kind: "ServiceAccount", Name: sa, Namespace: ns}},
	}
	c := fakeclient.New(t, fakeclient.WithObjects(preExistingSA, preExistingRB))

	ctx := context.Background()
	if err := ensureMetadataJobRBAC(ctx, c, logf.Log, ns, sa, sa); err != nil {
		t.Fatalf("ensureMetadataJobRBAC: %v", err)
	}

	// SA labels must be unchanged — proves we did NOT overwrite.
	gotSA := &corev1.ServiceAccount{}
	if err := c.Get(ctx, types.NamespacedName{Name: sa, Namespace: ns}, gotSA); err != nil {
		t.Fatalf("get SA: %v", err)
	}
	if gotSA.Labels["chart-managed"] != "true" {
		t.Errorf("ensureMetadataJobRBAC overwrote pre-existing SA labels, got %v", gotSA.Labels)
	}
	gotRB := &rbacv1.RoleBinding{}
	if err := c.Get(ctx, types.NamespacedName{Name: rbName, Namespace: constants.OMENamespace}, gotRB); err != nil {
		t.Fatalf("get RB: %v", err)
	}
	if gotRB.Labels["chart-managed"] != "true" {
		t.Errorf("ensureMetadataJobRBAC overwrote pre-existing RB labels, got %v", gotRB.Labels)
	}
}

func TestEnsureMetadataJobRBAC_NoOpWhenSANameEmpty(t *testing.T) {
	// The Image-must-be-configured guard in buildMetadataJob fires later
	// and surfaces a clear PVCConfigMissing status. This function should
	// not preempt that with a confusing nameless SA create error.
	c := fakeclient.New(t)

	ctx := context.Background()
	if err := ensureMetadataJobRBAC(ctx, c, logf.Log, "playground", "", ""); err != nil {
		t.Errorf("ensureMetadataJobRBAC with empty saName must be a no-op, got %v", err)
	}
}

func TestEnsureMetadataJobRBAC_PerSourceNSRoleBindingNamesAreDistinct(t *testing.T) {
	// Two BaseModels in two different user namespaces must both
	// successfully ensure their RBAC — the OME-ns RoleBindings must be
	// distinct so they don't overwrite each other's subjects.
	c := fakeclient.New(t)

	ctx := context.Background()
	if err := ensureMetadataJobRBAC(ctx, c, logf.Log, "playground", "ome-model-metadata", "ome-model-metadata"); err != nil {
		t.Fatalf("playground RBAC: %v", err)
	}
	if err := ensureMetadataJobRBAC(ctx, c, logf.Log, "research", "ome-model-metadata", "ome-model-metadata"); err != nil {
		t.Fatalf("research RBAC: %v", err)
	}

	for _, ns := range []string{"playground", "research"} {
		rbName := metadataJobOMENamespaceRoleBindingName("ome-model-metadata", ns)
		rb := &rbacv1.RoleBinding{}
		if err := c.Get(ctx, types.NamespacedName{Name: rbName, Namespace: constants.OMENamespace}, rb); err != nil {
			t.Errorf("expected RB %s/%s for source ns %s, got %v", constants.OMENamespace, rbName, ns, err)
			continue
		}
		if len(rb.Subjects) != 1 || rb.Subjects[0].Namespace != ns {
			t.Errorf("RB %q has subjects %+v, want single subject in ns %q", rbName, rb.Subjects, ns)
		}
	}
}

// The account and role names differ in the table below, so a writer
// that uses one name where the other belongs fails a row.
const (
	metadataJobTestNamespace = "team-a"
	metadataJobTestAccount   = "metadata-reader"
	metadataJobTestRole      = "metadata-writer"
	metadataJobTestBinding   = "metadata-reader-team-a"
)

type metadataJobRBACContextKey struct{}

// metadataJobRBACRule is one row of the rules ensureMetadataJobRBAC
// decides: the calls it makes in order, the lines it logs, the error
// it returns and which objects stand afterwards.
type metadataJobRBACRule struct {
	name         string
	jobNamespace string
	emptyAccount bool
	existing     []client.Object
	failCall     string
	failErr      error
	wantErr      string
	wantCalls    []string
	wantLogs     []string
	wantAccount  bool
	wantBinding  bool
	exact        bool
}

func TestEnsureMetadataJobRBAC_EachRule(t *testing.T) {
	ome := constants.OMENamespace
	getAccount := "get ServiceAccount team-a/metadata-reader ctx=kept"
	createAccount := "create ServiceAccount team-a/metadata-reader ctx=kept"
	getBinding := "get RoleBinding " + ome + "/metadata-reader-team-a ctx=kept"
	createBinding := "create RoleBinding " + ome + "/metadata-reader-team-a ctx=kept"
	allCalls := []string{getAccount, createAccount, getBinding, createBinding}
	accountLog := `{"logger":"","level":0,"msg":"Created metadata Job ServiceAccount","namespace":"team-a","name":"metadata-reader"}`
	bindingLog := `{"logger":"","level":0,"msg":"Created metadata Job RoleBinding in OME namespace","name":"metadata-reader-team-a","jobNamespace":"team-a","clusterRole":"metadata-writer"}`
	bothLogs := []string{accountLog, bindingLog}
	refused := stderrors.New("refused by the API")
	alreadyExists := &errors.StatusError{ErrStatus: metav1.Status{
		Reason: metav1.StatusReasonAlreadyExists, Message: "already exists"}}
	keptAccount := func() client.Object {
		return &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{
			Name: metadataJobTestAccount, Namespace: metadataJobTestNamespace,
			Labels: map[string]string{"kept": "yes"}}}
	}
	keptBinding := func() client.Object {
		return &rbacv1.RoleBinding{
			ObjectMeta: metav1.ObjectMeta{Name: metadataJobTestBinding, Namespace: ome,
				Labels: map[string]string{"kept": "yes"}},
			RoleRef:  rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: "kept-role"},
			Subjects: []rbacv1.Subject{{Kind: "User", Name: "kept-user"}}}
	}
	rules := []metadataJobRBACRule{
		{name: "an empty account name does nothing", emptyAccount: true},
		{name: "the operator namespace does nothing", jobNamespace: ome},
		{name: "both objects are created for a new namespace",
			wantCalls: allCalls, wantLogs: bothLogs, wantAccount: true, wantBinding: true, exact: true},
		{name: "both objects stay as they are when both exist",
			existing:  []client.Object{keptAccount(), keptBinding()},
			wantCalls: []string{getAccount, getBinding}, wantAccount: true, wantBinding: true},
		{name: "the binding is created when only the account exists",
			existing: []client.Object{keptAccount()}, wantLogs: []string{bindingLog},
			wantCalls: []string{getAccount, getBinding, createBinding}, wantAccount: true, wantBinding: true},
		{name: "the account is created when only the binding exists",
			existing: []client.Object{keptBinding()}, wantLogs: []string{accountLog},
			wantCalls: []string{getAccount, createAccount, getBinding}, wantAccount: true, wantBinding: true},
		{name: "a refused account read stops before any write",
			failCall: getAccount, failErr: refused, wantCalls: []string{getAccount},
			wantErr: "get metadata Job ServiceAccount team-a/metadata-reader: refused by the API"},
		{name: "a refused account create stops before the binding",
			failCall: createAccount, failErr: refused, wantCalls: []string{getAccount, createAccount},
			wantErr: "create metadata Job ServiceAccount team-a/metadata-reader: refused by the API"},
		{name: "an account create that already exists still logs and goes on",
			failCall: createAccount, failErr: alreadyExists,
			wantCalls: allCalls, wantLogs: bothLogs, wantBinding: true},
		{name: "a refused binding read leaves the created account",
			failCall: getBinding, failErr: refused, wantLogs: []string{accountLog}, wantAccount: true,
			wantCalls: []string{getAccount, createAccount, getBinding},
			wantErr:   "get metadata Job RoleBinding " + ome + "/metadata-reader-team-a: refused by the API"},
		{name: "a refused binding create leaves the created account",
			failCall: createBinding, failErr: refused, wantLogs: []string{accountLog}, wantAccount: true,
			wantCalls: allCalls,
			wantErr:   "create metadata Job RoleBinding " + ome + "/metadata-reader-team-a: refused by the API"},
		{name: "a binding create that already exists still logs and succeeds",
			failCall: createBinding, failErr: alreadyExists,
			wantCalls: allCalls, wantLogs: bothLogs, wantAccount: true},
	}
	for _, rule := range rules {
		t.Run(rule.name, func(t *testing.T) { runMetadataJobRBACRule(t, rule) })
	}
}

// runMetadataJobRBACRule runs one row through a client that records
// every get and create, counts every other write and every list, and
// refuses the one call the row names.
func runMetadataJobRBACRule(t *testing.T, rule metadataJobRBACRule) {
	t.Helper()
	var calls, logs []string
	creates := 0
	record := func(ctx context.Context, verb string, obj client.Object, key types.NamespacedName) string {
		kind := fmt.Sprintf("%T", obj)
		switch obj.(type) {
		case *corev1.ServiceAccount:
			kind = "ServiceAccount"
		case *rbacv1.RoleBinding:
			kind = "RoleBinding"
		}
		call := fmt.Sprintf("%s %s %s/%s ctx=%v", verb, kind, key.Namespace, key.Name,
			ctx.Value(metadataJobRBACContextKey{}))
		if verb == "create" {
			creates++
		}
		calls = append(calls, call)
		return call
	}
	hooks := interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if record(ctx, "get", obj, key) == rule.failCall {
				return rule.failErr
			}
			return c.Get(ctx, key, obj, opts...)
		},
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if record(ctx, "create", obj, client.ObjectKeyFromObject(obj)) == rule.failCall {
				return rule.failErr
			}
			return c.Create(ctx, obj, opts...)
		},
	}
	writes := fakeclient.CountingWrites()
	lists := fakeclient.CountingVerb(fakeclient.List)
	store := fakeclient.New(t, fakeclient.WithObjects(rule.existing...))
	c := fakeclient.Wrap(t, store, fakeclient.WithInterceptors(hooks), writes, lists)
	logger := funcr.NewJSON(func(line string) { logs = append(logs, line) }, funcr.Options{})
	ctx := context.WithValue(context.Background(), metadataJobRBACContextKey{}, "kept")
	jobNamespace := rule.jobNamespace
	if jobNamespace == "" {
		jobNamespace = metadataJobTestNamespace
	}
	accountName := metadataJobTestAccount
	if rule.emptyAccount {
		accountName = ""
	}
	err := ensureMetadataJobRBAC(ctx, c, logger, jobNamespace, accountName, metadataJobTestRole)
	gotErr := ""
	if err != nil {
		gotErr = err.Error()
		if rule.failErr != nil && !stderrors.Is(err, rule.failErr) {
			t.Errorf("error %q does not wrap the refused call's error", gotErr)
		}
	}
	if gotErr != rule.wantErr {
		t.Errorf("error = %q, want %q", gotErr, rule.wantErr)
	}
	if !reflect.DeepEqual(calls, rule.wantCalls) {
		t.Errorf("calls = %q, want %q", calls, rule.wantCalls)
	}
	if !reflect.DeepEqual(logs, rule.wantLogs) {
		t.Errorf("logs = %q, want %q", logs, rule.wantLogs)
	}
	if writes.Count() != creates || lists.Count() != 0 {
		t.Errorf("writes = %d for %d creates and lists = %d, want no write but the creates and no list",
			writes.Count(), creates, lists.Count())
	}
	checkMetadataJobRBACObjects(t, store, rule)
}

// checkMetadataJobRBACObjects reads the store behind the recording
// client, so the checks add no call of their own.
func checkMetadataJobRBACObjects(t *testing.T, store client.Client, rule metadataJobRBACRule) {
	t.Helper()
	ctx := context.Background()
	account := &corev1.ServiceAccount{}
	accountErr := store.Get(ctx, types.NamespacedName{
		Namespace: metadataJobTestNamespace, Name: metadataJobTestAccount}, account)
	if (accountErr == nil) != rule.wantAccount {
		t.Errorf("account standing = %v (err %v), want %v", accountErr == nil, accountErr, rule.wantAccount)
	}
	binding := &rbacv1.RoleBinding{}
	bindingErr := store.Get(ctx, types.NamespacedName{
		Namespace: constants.OMENamespace, Name: metadataJobTestBinding}, binding)
	if (bindingErr == nil) != rule.wantBinding {
		t.Errorf("binding standing = %v (err %v), want %v", bindingErr == nil, bindingErr, rule.wantBinding)
	}
	for _, existing := range rule.existing {
		if !reflect.DeepEqual(existing.GetLabels(), map[string]string{"kept": "yes"}) {
			continue
		}
		switch existing.(type) {
		case *corev1.ServiceAccount:
			if !reflect.DeepEqual(account.Labels, map[string]string{"kept": "yes"}) {
				t.Errorf("existing account labels = %v, want only the kept label", account.Labels)
			}
		case *rbacv1.RoleBinding:
			wantRef := rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: "kept-role"}
			wantSubjects := []rbacv1.Subject{{Kind: "User", Name: "kept-user"}}
			if !reflect.DeepEqual(binding.Labels, map[string]string{"kept": "yes"}) ||
				binding.RoleRef != wantRef || !reflect.DeepEqual(binding.Subjects, wantSubjects) {
				t.Errorf("existing binding = labels %v ref %+v subjects %+v, want it kept as it was",
					binding.Labels, binding.RoleRef, binding.Subjects)
			}
		}
	}
	if !rule.exact {
		return
	}
	// Compare the whole objects, so a field the writers do not set
	// today cannot appear unnoticed. The store sets the cleared
	// fields itself, so they say nothing about the writers.
	account.TypeMeta, binding.TypeMeta = metav1.TypeMeta{}, metav1.TypeMeta{}
	account.ResourceVersion, account.UID, account.Generation = "", "", 0
	account.CreationTimestamp, account.ManagedFields = metav1.Time{}, nil
	binding.ResourceVersion, binding.UID, binding.Generation = "", "", 0
	binding.CreationTimestamp, binding.ManagedFields = metav1.Time{}, nil
	wantAccount := &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{
		Name: metadataJobTestAccount, Namespace: metadataJobTestNamespace,
		Labels: map[string]string{"app.kubernetes.io/component": "ome-model-metadata-job"}}}
	if !reflect.DeepEqual(account, wantAccount) {
		t.Errorf("created account = %+v, want %+v", account, wantAccount)
	}
	wantBinding := &rbacv1.RoleBinding{
		ObjectMeta: metav1.ObjectMeta{
			Name: metadataJobTestBinding, Namespace: constants.OMENamespace,
			Labels: map[string]string{
				"app.kubernetes.io/component":          "ome-model-metadata-job",
				"models.ome/metadata-source-namespace": metadataJobTestNamespace,
			}},
		RoleRef:  rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: metadataJobTestRole},
		Subjects: []rbacv1.Subject{{Kind: "ServiceAccount", Name: metadataJobTestAccount, Namespace: metadataJobTestNamespace}},
	}
	if !reflect.DeepEqual(binding, wantBinding) {
		t.Errorf("created binding = %+v, want %+v", binding, wantBinding)
	}
}
