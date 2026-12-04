package controllers

import (
	"context"
	"fmt"
	"sort"
	"strconv"

	fdbv1beta2 "github.com/FoundationDB/fdb-kubernetes-operator/v2/api/v1beta2"
	"github.com/FoundationDB/fdb-kubernetes-operator/v2/internal"
	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	retainPVCsAnnotation        = "netphys.v-sekai.org/retain-pvcs"
	pvcRetentionStateAnnotation = "netphys.v-sekai.org/pvc-retention-state"
	retainedPVC                 = "retained"
	quarantinedPVC              = "quarantined"
)

func retainPVCsOnRemoval(cluster *fdbv1beta2.FoundationDBCluster) (bool, error) {
	value, present := cluster.Annotations[retainPVCsAnnotation]
	if !present {
		return false, nil
	}
	retain, err := strconv.ParseBool(value)
	if err != nil {
		return false, fmt.Errorf("invalid %s annotation %q: %w", retainPVCsAnnotation, value, err)
	}
	return retain, nil
}

func retainedProcessGroups(
	ctx context.Context,
	r *FoundationDBClusterReconciler,
	cluster *fdbv1beta2.FoundationDBCluster,
	usedIDs map[fdbv1beta2.ProcessClass]map[int]bool,
	exclusions map[fdbv1beta2.ProcessGroupID]fdbv1beta2.None,
	reuse bool,
	exclusionsErr error,
) (map[fdbv1beta2.ProcessClass][]fdbv1beta2.ProcessGroupID, error) {
	pvcs := &corev1.PersistentVolumeClaimList{}
	if err := r.List(ctx, pvcs, internal.GetPodListOptions(cluster, "", "")...); err != nil {
		return nil, err
	}
	pods := &corev1.PodList{}
	if reuse {
		if err := r.List(ctx, pods, client.InNamespace(cluster.Namespace)); err != nil {
			return nil, err
		}
	}
	sort.Slice(pvcs.Items, func(i, j int) bool { return pvcs.Items[i].Name < pvcs.Items[j].Name })
	candidates := make(map[fdbv1beta2.ProcessClass][]fdbv1beta2.ProcessGroupID)
	for _, pvc := range pvcs.Items {
		state := pvc.Annotations[pvcRetentionStateAnnotation]
		if state != retainedPVC && state != quarantinedPVC {
			continue
		}
		processClass := internal.ProcessClassFromLabels(cluster, pvc.Labels)
		id := fdbv1beta2.ProcessGroupID(pvc.Labels[cluster.GetProcessGroupIDLabel()])
		number, err := id.GetIDNumber()
		if err != nil {
			return nil, fmt.Errorf("invalid process group ID on retained PVC %s: %w", pvc.Name, err)
		}
		_, expectedID := cluster.GetProcessGroupID(processClass, number)
		group := fdbv1beta2.NewProcessGroupStatus(id, processClass, nil)
		if id != expectedID || pvc.Name != group.GetPvcName(cluster) || !metav1.IsControlledBy(&pvc, cluster) {
			return nil, fmt.Errorf("retained PVC %s has incompatible identity or ownership", pvc.Name)
		}
		if usedIDs[processClass] == nil {
			usedIDs[processClass] = map[int]bool{}
		}
		inUse := usedIDs[processClass][number]
		usedIDs[processClass][number] = true
		if state != retainedPVC || !reuse || inUse {
			continue
		}
		if exclusionsErr != nil {
			return nil, fmt.Errorf("cannot reuse PVC %s without checking exclusions: %w", pvc.Name, exclusionsErr)
		}
		if _, excluded := exclusions[id]; excluded {
			return nil, fmt.Errorf("cannot reuse PVC %s while process group %s is excluded", pvc.Name, id)
		}
		if !pvc.DeletionTimestamp.IsZero() || pvc.Status.Phase != corev1.ClaimBound {
			return nil, fmt.Errorf("retained PVC %s is not bound or is being deleted", pvc.Name)
		}
		desired, err := internal.GetPvc(cluster, group)
		if err != nil {
			return nil, err
		}
		if desired == nil || pvc.Annotations[fdbv1beta2.LastSpecKey] == "" ||
			pvc.Annotations[fdbv1beta2.LastSpecKey] != desired.Annotations[fdbv1beta2.LastSpecKey] {
			return nil, fmt.Errorf("retained PVC %s does not match the desired PVC spec", pvc.Name)
		}
		actualSpec := pvc.Spec.DeepCopy()
		actualSpec.VolumeName = ""
		if desired.Spec.StorageClassName == nil {
			actualSpec.StorageClassName = nil
		}
		if desired.Spec.VolumeMode == nil && actualSpec.VolumeMode != nil &&
			*actualSpec.VolumeMode == corev1.PersistentVolumeFilesystem {
			actualSpec.VolumeMode = nil
		}
		if !apiequality.Semantic.DeepEqual(*actualSpec, desired.Spec) {
			return nil, fmt.Errorf("retained PVC %s has a modified PVC spec", pvc.Name)
		}
		_, err = r.PodLifecycleManager.GetPod(ctx, r, cluster, group.GetPodName(cluster))
		if err == nil {
			return nil, fmt.Errorf("cannot reuse PVC %s while its Pod exists", pvc.Name)
		}
		if !k8serrors.IsNotFound(err) {
			return nil, fmt.Errorf("checking Pod for retained PVC %s: %w", pvc.Name, err)
		}
		for _, pod := range pods.Items {
			for _, volume := range pod.Spec.Volumes {
				if volume.PersistentVolumeClaim != nil && volume.PersistentVolumeClaim.ClaimName == pvc.Name {
					return nil, fmt.Errorf("cannot reuse PVC %s while Pod %s references it", pvc.Name, pod.Name)
				}
			}
		}
		candidates[processClass] = append(candidates[processClass], id)
	}
	return candidates, nil
}
