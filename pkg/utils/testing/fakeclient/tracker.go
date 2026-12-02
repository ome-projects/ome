/*
Copyright 2015 The Kubernetes Authors.
Copyright 2025 The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package fakeclient

import (
	"fmt"
	"strings"
	"unicode/utf8"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/meta/testrestmapper"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	kerrors "k8s.io/apimachinery/pkg/util/errors"
	"k8s.io/apimachinery/pkg/util/managedfields"
	clientgoapplyconfigurations "k8s.io/client-go/applyconfigurations"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	clienttesting "k8s.io/client-go/testing"
	"sigs.k8s.io/structured-merge-diff/v6/typed"
)

// managedFieldsTracker records field ownership for each write to one fake store.
type managedFieldsTracker struct {
	clienttesting.ObjectTracker
	scheme          *runtime.Scheme
	objectConverter runtime.ObjectConvertor
	typeConverter   managedfields.TypeConverter
}

var _ clienttesting.ObjectTracker = &managedFieldsTracker{}

// NewManagedFieldsTracker returns an object tracker for one fake client. The
// store starts empty and uses the fake client builder's default type converters.
func NewManagedFieldsTracker(scheme *runtime.Scheme) clienttesting.ObjectTracker {
	clientGoScheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(clientGoScheme); err != nil {
		panic(fmt.Sprintf("failed to construct client-go scheme: %v", err))
	}
	return &managedFieldsTracker{
		ObjectTracker:   clienttesting.NewObjectTracker(scheme, serializer.NewCodecFactory(scheme).UniversalDecoder()),
		scheme:          scheme,
		objectConverter: scheme,
		typeConverter: orderedTypeConverter{upstreams: []managedfields.TypeConverter{
			clientgoapplyconfigurations.NewTypeConverter(clientGoScheme),
			managedfields.NewDeducedTypeConverter(),
		}},
	}
}

// kindFor reads the live scheme. The library handles partial requests, name
// collisions and the metadata kinds it excludes from resource lookup.
func (t *managedFieldsTracker) kindFor(gvr schema.GroupVersionResource) (schema.GroupVersionKind, error) {
	if gvr.Resource != "" && gvr.Version != "" && gvr.Version != runtime.APIVersionInternal {
		if kind, ok := t.uniqueKind(gvr); ok {
			return kind, nil
		}
	}
	return testrestmapper.TestOnlyStaticRESTMapper(t.scheme).KindFor(gvr)
}

func (t *managedFieldsTracker) uniqueKind(gvr schema.GroupVersionResource) (schema.GroupVersionKind, bool) {
	var match schema.GroupVersionKind
	for kind := range t.scheme.AllKnownTypes() {
		if kind.Version != gvr.Version || (gvr.Group != "" && kind.Group != gvr.Group) {
			continue
		}
		if differentInitial(kind.Kind, gvr.Resource) {
			continue
		}
		plural, singular := meta.UnsafeGuessKindToResource(kind)
		if plural.Resource != gvr.Resource && singular.Resource != gvr.Resource {
			continue
		}
		if !match.Empty() || kind.Kind == "Status" || strings.HasSuffix(kind.Kind, "Options") {
			return schema.GroupVersionKind{}, false
		}
		match = kind
	}
	return match, !match.Empty()
}

// Singular and plural share the first letter of a multi-letter ASCII kind.
// Other initials go through Kubernetes' resource-name conversion.
func differentInitial(kind, resource string) bool {
	return len(kind) > 1 && kind[0] < utf8.RuneSelf && resource[0] < utf8.RuneSelf &&
		!strings.EqualFold(kind[:1], resource[:1])
}

// resolve maps the written resource to its kind and hands back the field
// manager that owns the managed fields entries for that kind.
func (t *managedFieldsTracker) resolve(gvr schema.GroupVersionResource) (schema.GroupVersionKind, *managedfields.FieldManager, error) {
	gvk, err := t.kindFor(gvr)
	if err != nil {
		return schema.GroupVersionKind{}, nil, err
	}
	mgr, err := t.fieldManagerFor(gvk)
	if err != nil {
		return schema.GroupVersionKind{}, nil, err
	}
	return gvk, mgr, nil
}

func (t *managedFieldsTracker) Create(gvr schema.GroupVersionResource, obj runtime.Object, ns string, vopts ...metav1.CreateOptions) error {
	opts, err := singleOpt(vopts)
	if err != nil {
		return err
	}
	gvk, mgr, err := t.resolve(gvr)
	if err != nil {
		return err
	}

	objType, err := meta.TypeAccessor(obj)
	if err != nil {
		return err
	}
	apiVersion, kind := gvk.ToAPIVersionAndKind()
	objType.SetAPIVersion(apiVersion)
	objType.SetKind(kind)

	objMeta, err := meta.Accessor(obj)
	if err != nil {
		return err
	}
	liveObject, err := t.ObjectTracker.Get(gvr, ns, objMeta.GetName(), metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		liveObject, err = t.scheme.New(gvk)
		if err != nil {
			return err
		}
		liveObject.GetObjectKind().SetGroupVersionKind(gvk)
	} else if err != nil {
		return err
	}
	objWithManagedFields, err := mgr.Update(liveObject, obj, opts.FieldManager)
	if err != nil {
		return err
	}
	return t.ObjectTracker.Create(gvr, objWithManagedFields, ns, opts)
}

func (t *managedFieldsTracker) Update(gvr schema.GroupVersionResource, obj runtime.Object, ns string, vopts ...metav1.UpdateOptions) error {
	opts, err := singleOpt(vopts)
	if err != nil {
		return err
	}
	objWithManagedFields, err := t.merged(gvr, obj, ns, opts.FieldManager)
	if err != nil {
		return err
	}
	return t.ObjectTracker.Update(gvr, objWithManagedFields, ns, opts)
}

func (t *managedFieldsTracker) Patch(gvr schema.GroupVersionResource, patchedObject runtime.Object, ns string, vopts ...metav1.PatchOptions) error {
	opts, err := singleOpt(vopts)
	if err != nil {
		return err
	}
	objWithManagedFields, err := t.merged(gvr, patchedObject, ns, opts.FieldManager)
	if err != nil {
		return err
	}
	return t.ObjectTracker.Patch(gvr, objWithManagedFields, ns, opts)
}

// merged runs the field manager over the stored object and the incoming
// write, and hands back the object the tracker stores.
func (t *managedFieldsTracker) merged(gvr schema.GroupVersionResource, obj runtime.Object, ns, manager string) (runtime.Object, error) {
	_, mgr, err := t.resolve(gvr)
	if err != nil {
		return nil, err
	}
	objMeta, err := meta.Accessor(obj)
	if err != nil {
		return nil, err
	}
	oldObj, err := t.ObjectTracker.Get(gvr, ns, objMeta.GetName(), metav1.GetOptions{})
	if err != nil {
		return nil, err
	}
	return mgr.Update(oldObj, obj, manager)
}

func (t *managedFieldsTracker) Apply(gvr schema.GroupVersionResource, applyConfiguration runtime.Object, ns string, vopts ...metav1.PatchOptions) error {
	opts, err := singleOpt(vopts)
	if err != nil {
		return err
	}
	gvk, err := t.kindFor(gvr)
	if err != nil {
		return err
	}
	applyConfigurationMeta, err := meta.Accessor(applyConfiguration)
	if err != nil {
		return err
	}

	exists := true
	liveObject, err := t.ObjectTracker.Get(gvr, ns, applyConfigurationMeta.GetName(), metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		exists = false
		liveObject, err = t.scheme.New(gvk)
		if err != nil {
			return err
		}
		liveObject.GetObjectKind().SetGroupVersionKind(gvk)
	} else if err != nil {
		return err
	}
	mgr, err := t.fieldManagerFor(gvk)
	if err != nil {
		return err
	}
	force := false
	if opts.Force != nil {
		force = *opts.Force
	}
	objWithManagedFields, err := mgr.Apply(liveObject, applyConfiguration, opts.FieldManager, force)
	if err != nil {
		return err
	}

	if !exists {
		return t.ObjectTracker.Create(gvr, objWithManagedFields, ns, metav1.CreateOptions{
			DryRun:          opts.DryRun,
			FieldManager:    opts.FieldManager,
			FieldValidation: opts.FieldValidation,
		})
	}
	return t.ObjectTracker.Update(gvr, objWithManagedFields, ns, metav1.UpdateOptions{
		DryRun:          opts.DryRun,
		FieldManager:    opts.FieldManager,
		FieldValidation: opts.FieldValidation,
	})
}

// Add validates field ownership when the fake client seeds its store.
// The client passes each list item separately after converting it to its stored type.
func (t *managedFieldsTracker) Add(obj runtime.Object) error {
	accessor, err := meta.Accessor(obj)
	if err == nil && len(accessor.GetManagedFields()) > 0 {
		if err := managedfields.ValidateManagedFields(accessor.GetManagedFields()); err != nil {
			return fmt.Errorf("invalid managedFields on %T: %w", obj, err)
		}
	}
	return t.ObjectTracker.Add(obj)
}

func (t *managedFieldsTracker) fieldManagerFor(gvk schema.GroupVersionKind) (*managedfields.FieldManager, error) {
	return managedfields.NewDefaultFieldManager(
		t.typeConverter,
		t.objectConverter,
		&emptyDefaulter{},
		t.scheme,
		gvk,
		gvk.GroupVersion(),
		"",
		nil)
}

// emptyDefaulter applies no defaults. The fake server stores what the
// writer handed in, and the field manager needs a defaulter value.
type emptyDefaulter struct{}

func (d *emptyDefaulter) Default(_ runtime.Object) {}

// singleOpt keeps the one options value a write carries, or the zero value
// when the caller passed none. A write never carries two.
func singleOpt[T any](opts []T) (T, error) {
	var none T
	switch len(opts) {
	case 0:
		return none, nil
	case 1:
		return opts[0], nil
	default:
		return none, fmt.Errorf("expected only one option argument but got %d", len(opts))
	}
}

// orderedTypeConverter tries each converter in turn and keeps the first
// one that reads the object. The fake client builder pairs the same two.
type orderedTypeConverter struct {
	upstreams []managedfields.TypeConverter
}

func (m orderedTypeConverter) ObjectToTyped(r runtime.Object, o ...typed.ValidationOptions) (*typed.TypedValue, error) {
	var errs []error
	for _, u := range m.upstreams {
		res, err := u.ObjectToTyped(r, o...)
		if err != nil {
			errs = append(errs, err)
			continue
		}

		return res, nil
	}

	return nil, fmt.Errorf("failed to convert Object to TypedValue: %w", kerrors.NewAggregate(errs))
}

func (m orderedTypeConverter) TypedToObject(v *typed.TypedValue) (runtime.Object, error) {
	var errs []error
	for _, u := range m.upstreams {
		res, err := u.TypedToObject(v)
		if err != nil {
			errs = append(errs, err)
			continue
		}

		return res, nil
	}

	return nil, fmt.Errorf("failed to convert TypedValue to Object: %w", kerrors.NewAggregate(errs))
}
