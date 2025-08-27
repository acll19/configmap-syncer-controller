/*
Copyright 2025.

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

package controller

import (
	"context"
	"fmt"
	"maps"
	"reflect"
	"slices"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	learningv1alpha1 "aca.com/configmap-syncer/api/v1alpha1"
)

// SyncedConfigMapReconciler reconciles a SyncedConfigMap object
type SyncedConfigMapReconciler struct {
	client.Client
	Scheme *runtime.Scheme
}

// +kubebuilder:rbac:groups=learning.aca.com,resources=syncedconfigmaps,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=learning.aca.com,resources=syncedconfigmaps/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=learning.aca.com,resources=syncedconfigmaps/finalizers,verbs=update

// +kubebuilder:rbac:groups=core,resources=configmaps,verbs=get;list;watch;create;update;patch;delete

// Reconcile is part of the main kubernetes reconciliation loop which aims to
// move the current state of the cluster closer to the desired state.
// TODO(user): Modify the Reconcile function to compare the state specified by
// the SyncedConfigMap object against the actual cluster state, and then
// perform operations to make the cluster state reflect the state specified by
// the user.
//
// For more details, check Reconcile and its Result here:
// - https://pkg.go.dev/sigs.k8s.io/controller-runtime@v0.21.0/pkg/reconcile
func (r *SyncedConfigMapReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	scm := learningv1alpha1.SyncedConfigMap{}
	if err := r.Get(ctx, req.NamespacedName, &scm); err != nil {
		if apierrors.IsNotFound(err) {
			log.Info("SyncedConfigMap resource not found. Ignoring since it must be deleted")
			return ctrl.Result{}, nil
		}
		log.Error(err, "failed to get SyncedConfigMap")
		return ctrl.Result{}, err
	}

	nameOverrideStatus := make([]learningv1alpha1.NameOverride, 0)
	shouldUpdateStatus := false
	for _, ns := range scm.Spec.Namespaces {
		name := scm.ObjectMeta.Name
		idx := slices.IndexFunc(scm.Spec.NameOverrides, func(nso learningv1alpha1.NameOverride) bool {
			return nso.Namespace == ns
		})

		if idx >= 0 {
			name = scm.Spec.NameOverrides[idx].Name
		}

		targetCM := &corev1.ConfigMap{}
		err := r.Get(ctx, types.NamespacedName{Name: name, Namespace: ns}, targetCM)

		if apierrors.IsNotFound(err) {
			// Maybe check if an old one exists under scm.GetName(). If so, delete it
			foundOld := false
			oldCM := &corev1.ConfigMap{}
			if err = r.Get(ctx, types.NamespacedName{Name: scm.GetName(), Namespace: ns}, oldCM); err == nil {
				foundOld = true
				err = r.Delete(ctx, oldCM)
				if err != nil {
					return r.updateErrorStatusCondition(ctx, scm, err, log)
				}
			}

			// ...or had a different name override, delete it
			if !foundOld {
				oldIdx := slices.IndexFunc(scm.Status.NameOverrides, func(nso learningv1alpha1.NameOverride) bool {
					return nso.Namespace == ns
				})

				if oldIdx >= 0 {
					foundOld = true
					previousNameOverride := scm.Status.NameOverrides[oldIdx].Name
					if err = r.Get(ctx, types.NamespacedName{Name: previousNameOverride, Namespace: ns}, oldCM); err == nil {
						err = r.Delete(ctx, oldCM)
						if err != nil {
							return r.updateErrorStatusCondition(ctx, scm, err, log)
						}
					}
				}
			}

			// Now create fresh with correct name
			newCM := r.configMapForSyncedConfigMap(name, ns, scm.Spec)
			if err := controllerutil.SetControllerReference(&scm, newCM, r.Scheme); err != nil {
				return r.updateErrorStatusCondition(ctx, scm, err, log)
			}

			shouldUpdateStatus = true
			if err := r.Create(ctx, newCM); err != nil {
				return r.updateErrorStatusCondition(ctx, scm, err, log)
			}

			if idx >= 0 {
				nameOverrideStatus = append(nameOverrideStatus, learningv1alpha1.NameOverride{
					Namespace: ns,
					Name:      name,
				})
			}
		} else if err != nil {
			return ctrl.Result{}, err
		} else {
			// Only update when there are changes
			if maps.Equal(scm.Spec.Data, targetCM.Data) && reflect.DeepEqual(targetCM.BinaryData, scm.Spec.BinaryData) {
				continue
			}
			if err := r.updateConfigMap(ctx, targetCM, scm, log, name, ns); err != nil {
				return r.updateErrorStatusCondition(ctx, scm, err, log)
			}

			if idx >= 0 {
				nameOverrideStatus = append(nameOverrideStatus, learningv1alpha1.NameOverride{
					Namespace: scm.GetNamespace(),
					Name:      name,
				})
			}
		}
	}

	if shouldUpdateStatus {
		err := retry.RetryOnConflict(retry.DefaultBackoff, func() error {
			err := r.Get(ctx, req.NamespacedName, &scm)
			if err != nil {
				return err
			}

			meta.SetStatusCondition(&scm.Status.Conditions, metav1.Condition{
				Type:               "Ready",
				Status:             metav1.ConditionTrue,
				Reason:             "Synced",
				Message:            "Successfully synced ConfigMap to all required namespaces",
				LastTransitionTime: metav1.Now(),
			})

			scm.Status.NameOverrides = nameOverrideStatus

			return r.Status().Update(ctx, &scm)
		})

		if err != nil {
			log.Error(err, "error updating controller status")
			return ctrl.Result{}, err
		}
	}

	log.Info("successfully synced ConfigMap to all required namespaces")
	return ctrl.Result{}, nil
}

func (r *SyncedConfigMapReconciler) updateErrorStatusCondition(ctx context.Context, scm learningv1alpha1.SyncedConfigMap, err error, log logr.Logger) (ctrl.Result, error) {
	meta.SetStatusCondition(&scm.Status.Conditions, metav1.Condition{
		Type:               "Ready",
		Status:             metav1.ConditionFalse,
		Reason:             "Error",
		Message:            err.Error(),
		LastTransitionTime: metav1.Now(),
	})

	if e := r.Status().Update(ctx, &scm); e != nil {
		log.Error(e, "error updating controller status")
		return ctrl.Result{}, err
	}
	return ctrl.Result{}, err
}

func (r *SyncedConfigMapReconciler) updateConfigMap(ctx context.Context, cm *corev1.ConfigMap, scm learningv1alpha1.SyncedConfigMap, log logr.Logger, name string, ns string) error {
	cm.Data = scm.Spec.Data
	cm.BinaryData = scm.Spec.BinaryData
	if err := r.Update(ctx, cm, &client.UpdateOptions{}); err != nil {
		log.Error(err, fmt.Sprintf("error updating ConfigMap %s in namespace %s", name, ns))
		return err
	}
	return nil
}

func (r *SyncedConfigMapReconciler) createConfigMap(ctx context.Context, cm *corev1.ConfigMap, scm learningv1alpha1.SyncedConfigMap, name string, ns string) error {
	cm.Data = scm.Spec.Data
	cm.BinaryData = scm.Spec.BinaryData
	if err := r.Create(ctx, cm, &client.CreateOptions{}); err != nil {
		return err
	}
	return nil
}

func (r *SyncedConfigMapReconciler) configMapForSyncedConfigMap(name, namespace string, spec learningv1alpha1.SyncedConfigMapSpec) *corev1.ConfigMap {
	cm := corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: namespace,
			Labels: map[string]string{
				"managed-by": "configmap-syncer",
			},
		},
		Data:       spec.Data,
		BinaryData: spec.BinaryData,
	}
	return &cm
}

// SetupWithManager sets up the controller with the Manager.
func (r *SyncedConfigMapReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&learningv1alpha1.SyncedConfigMap{}).
		Owns(&corev1.ConfigMap{}).
		Named("syncedconfigmap").
		Complete(r)
}
