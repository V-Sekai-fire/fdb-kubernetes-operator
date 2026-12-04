/*
 * add_pvcs.go
 *
 * This source file is part of the FoundationDB open source project
 *
 * Copyright 2018-2026 Apple Inc. and the FoundationDB project authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package controllers

import (
	"context"
	"fmt"

	"github.com/go-logr/logr"

	"github.com/FoundationDB/fdb-kubernetes-operator/v2/internal"

	fdbv1beta2 "github.com/FoundationDB/fdb-kubernetes-operator/v2/api/v1beta2"
	corev1 "k8s.io/api/core/v1"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// addPVCs provides a reconciliation step for adding new PVCs to a cluster.
type addPVCs struct{}

// reconcile runs the reconciler's work.
func (a addPVCs) reconcile(
	ctx context.Context,
	r *FoundationDBClusterReconciler,
	cluster *fdbv1beta2.FoundationDBCluster,
	_ *fdbv1beta2.FoundationDBStatus,
	logger logr.Logger,
) *requeue {
	registry, err := retainedPVCRegistry(ctx, r, cluster)
	if err != nil {
		return &requeue{curError: err}
	}
	for _, processGroup := range cluster.Status.ProcessGroups {
		if processGroup.IsMarkedForRemoval() && processGroup.IsExcluded() {
			continue
		}

		pvc, err := internal.GetPvc(cluster, processGroup)
		if err != nil {
			return &requeue{curError: err}
		}

		if pvc == nil {
			continue
		}
		existingPVC := &corev1.PersistentVolumeClaim{}

		err = r.Get(ctx, client.ObjectKey{Namespace: pvc.Namespace, Name: pvc.Name}, existingPVC)
		recorded := registry != nil && registry.Data[string(processGroup.ProcessGroupID)] != ""
		if recorded && k8serrors.IsNotFound(err) {
			return &requeue{curError: fmt.Errorf("recorded retained PVC %s is missing", pvc.Name), delayedRequeue: true}
		}
		if err != nil {
			if !k8serrors.IsNotFound(err) {
				return &requeue{curError: err, delayedRequeue: true}
			}

			owner := internal.BuildOwnerReference(cluster.TypeMeta, cluster.ObjectMeta)
			pvc.OwnerReferences = owner
			logger.V(1).Info("Creating PVC", "name", pvc.Name)
			err = r.Create(ctx, pvc)
			if err != nil {
				return &requeue{curError: err, delayedRequeue: true}
			}
		} else if recorded {
			if err := validateRecordedPVC(registry, cluster, processGroup.ProcessGroupID, existingPVC); err != nil {
				return &requeue{curError: err, delayedRequeue: true}
			}
			if existingPVC.Annotations[pvcRetentionStateAnnotation] != retainedPVC {
				return &requeue{curError: fmt.Errorf("recorded PVC %s is not eligible for reuse", existingPVC.Name), delayedRequeue: true}
			}
		}
	}

	return nil
}
