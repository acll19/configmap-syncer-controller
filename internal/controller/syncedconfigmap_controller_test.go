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

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	learningv1alpha1 "aca.com/configmap-syncer/api/v1alpha1"
)

var _ = Describe("SyncedConfigMap Controller", func() {
	Context("When reconciling a resource", func() {
		const resourceName = "test-resource"

		ctx := context.Background()

		typeNamespacedName := types.NamespacedName{
			Name:      resourceName,
			Namespace: "default",
		}
		syncedconfigmap := &learningv1alpha1.SyncedConfigMap{}

		BeforeEach(func() {
			By("creating the custom resource for the Kind SyncedConfigMap")
			err := k8sClient.Get(ctx, typeNamespacedName, syncedconfigmap)
			if err != nil && errors.IsNotFound(err) {
				resource := &learningv1alpha1.SyncedConfigMap{
					ObjectMeta: metav1.ObjectMeta{
						Name:      resourceName,
						Namespace: "default",
					},
					Spec: learningv1alpha1.SyncedConfigMapSpec{
						Data: map[string]string{
							"test-config.yaml": "some-config",
						},
						Namespaces: []string{
							"default",
						},
					},
				}
				Expect(k8sClient.Create(ctx, resource)).To(Succeed())
			}
		})

		AfterEach(func() {
			// TODO(user): Cleanup logic after each test, like removing the resource instance.
			resource := &learningv1alpha1.SyncedConfigMap{}
			err := k8sClient.Get(ctx, typeNamespacedName, resource)
			Expect(err).NotTo(HaveOccurred())

			By("Cleanup the specific resource instance SyncedConfigMap")
			Expect(k8sClient.Delete(ctx, resource)).To(Succeed())
		})

		It("should successfully reconcile the resource", func() {
			By("Reconciling the created resource")
			controllerReconciler := &SyncedConfigMapReconciler{
				Client: k8sClient,
				Scheme: k8sClient.Scheme(),
			}

			_, err := controllerReconciler.Reconcile(ctx, reconcile.Request{
				NamespacedName: typeNamespacedName,
			})
			Expect(err).NotTo(HaveOccurred())

			resource := &learningv1alpha1.SyncedConfigMap{}
			err = k8sClient.Get(ctx, typeNamespacedName, resource)
			Expect(err).NotTo(HaveOccurred())
			Expect(resource.Status.Conditions[0].Status).To(Equal(metav1.ConditionTrue))
		})

		It("should apply name overrides correctly", func() {
			resource := &learningv1alpha1.SyncedConfigMap{}

			err := k8sClient.Get(ctx, typeNamespacedName, resource)
			Expect(err).NotTo(HaveOccurred())

			cmName := "new-name-cm"
			resource.Spec.NameOverrides = []learningv1alpha1.NameOverride{
				{
					Name:      cmName,
					Namespace: "default",
				},
			}
			err = k8sClient.Update(ctx, resource, &client.UpdateOptions{})
			Expect(err).NotTo(HaveOccurred())

			controllerReconciler := &SyncedConfigMapReconciler{
				Client: k8sClient,
				Scheme: k8sClient.Scheme(),
			}

			_, err = controllerReconciler.Reconcile(ctx, reconcile.Request{
				NamespacedName: typeNamespacedName,
			})
			Expect(err).NotTo(HaveOccurred())
			err = k8sClient.Get(ctx, typeNamespacedName, resource)
			Expect(err).NotTo(HaveOccurred())
			Expect(resource.Status.Conditions[0].Status).To(Equal(metav1.ConditionTrue))
			Expect(resource.Status.NameOverrides[0].Name).To(Equal(cmName))

			cm := corev1.ConfigMap{}
			err = k8sClient.Get(ctx, types.NamespacedName{Namespace: "default", Name: cmName}, &cm)
			Expect(err).NotTo(HaveOccurred())
			Expect(cm.GetName()).To(Equal(cmName))

			cmName = "another-new-name"
			resource.Spec.NameOverrides = []learningv1alpha1.NameOverride{
				{
					Name:      cmName,
					Namespace: "default",
				},
			}
			err = k8sClient.Update(ctx, resource, &client.UpdateOptions{})
			Expect(err).NotTo(HaveOccurred())

			_, err = controllerReconciler.Reconcile(ctx, reconcile.Request{
				NamespacedName: typeNamespacedName,
			})
			Expect(err).NotTo(HaveOccurred())
			err = k8sClient.Get(ctx, typeNamespacedName, resource)
			Expect(err).NotTo(HaveOccurred())
			Expect(resource.Status.NameOverrides[0].Name).To(Equal(cmName))

			cmName = "another-new-new-name"
			resource.Spec.NameOverrides = []learningv1alpha1.NameOverride{
				{
					Name:      cmName,
					Namespace: "default",
				},
			}
			err = k8sClient.Update(ctx, resource, &client.UpdateOptions{})
			Expect(err).NotTo(HaveOccurred())

			_, err = controllerReconciler.Reconcile(ctx, reconcile.Request{
				NamespacedName: typeNamespacedName,
			})
			Expect(err).NotTo(HaveOccurred())

			configMaps := &corev1.ConfigMapList{}
			labelSelector, err := metav1.LabelSelectorAsSelector(&metav1.LabelSelector{
				MatchLabels: map[string]string{
					"managed-by": "configmap-syncer",
				},
			})
			Expect(err).NotTo(HaveOccurred())

			err = k8sClient.List(ctx, configMaps, &client.ListOptions{
				Namespace:     "default",
				LabelSelector: labelSelector,
			})
			Expect(err).NotTo(HaveOccurred())
			Expect(configMaps.Items).To(HaveLen(1))
		})
	})
})
