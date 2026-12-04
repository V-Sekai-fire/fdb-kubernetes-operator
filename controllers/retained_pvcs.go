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
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

const (
	retainPVCsAnnotation        = "netphys.v-sekai.org/retain-pvcs"
	pvcRetentionStateAnnotation = "netphys.v-sekai.org/pvc-retention-state"
	retainedPVC                 = "retained"
	quarantinedPVC              = "quarantined"
	retainedPVCFinalizer        = "netphys.v-sekai.org/retain-pvc"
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

func retainedPVCRegistry(
	ctx context.Context,
	r *FoundationDBClusterReconciler,
	cluster *fdbv1beta2.FoundationDBCluster,
) (*corev1.ConfigMap, error) {
	registry := &corev1.ConfigMap{}
	err := r.Get(ctx, client.ObjectKey{Namespace: cluster.Namespace, Name: cluster.Name + "-retained-pvc-uids"}, registry)
	if k8serrors.IsNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if !metav1.IsControlledBy(registry, cluster) {
		return nil, fmt.Errorf("retained PVC registry %s has incompatible ownership", registry.Name)
	}
	return registry, nil
}

func retainProcessGroupPVC(
	ctx context.Context,
	r *FoundationDBClusterReconciler,
	cluster *fdbv1beta2.FoundationDBCluster,
	group *fdbv1beta2.ProcessGroupStatus,
) (bool, error) {
	retain, err := retainPVCsOnRemoval(cluster)
	if err != nil || retain || group.GetCondition(fdbv1beta2.RetainPVCOnShrink) != nil {
		return retain || group.GetCondition(fdbv1beta2.RetainPVCOnShrink) != nil, err
	}
	registry, err := retainedPVCRegistry(ctx, r, cluster)
	if err != nil {
		return false, err
	}
	return registry != nil && registry.Data[string(group.ProcessGroupID)] != "", nil
}

func validateRetainedPVCIdentity(
	cluster *fdbv1beta2.FoundationDBCluster,
	pvc *corev1.PersistentVolumeClaim,
) error {
	if pvc.UID == "" || !metav1.IsControlledBy(pvc, cluster) {
		return fmt.Errorf("PVC %s has no UID or has incompatible ownership", pvc.Name)
	}
	return nil
}

func recordRetainedPVC(
	ctx context.Context,
	r *FoundationDBClusterReconciler,
	cluster *fdbv1beta2.FoundationDBCluster,
	group *fdbv1beta2.ProcessGroupStatus,
	pvc *corev1.PersistentVolumeClaim,
) error {
	if err := validateRetainedPVCIdentity(cluster, pvc); err != nil {
		return err
	}
	if !controllerutil.ContainsFinalizer(pvc, retainedPVCFinalizer) {
		return fmt.Errorf("PVC %s lacks its retention finalizer", pvc.Name)
	}
	registry, err := retainedPVCRegistry(ctx, r, cluster)
	if err != nil {
		return err
	}
	if registry == nil {
		registry = &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{
				Name:      cluster.Name + "-retained-pvc-uids",
				Namespace: cluster.Namespace,
				OwnerReferences: []metav1.OwnerReference{
					*metav1.NewControllerRef(cluster, fdbv1beta2.SchemeGroupVersion.WithKind("FoundationDBCluster")),
				},
			},
			Data: map[string]string{string(group.ProcessGroupID): string(pvc.UID)},
		}
		return r.Create(ctx, registry)
	}
	if registry.Data == nil {
		registry.Data = map[string]string{}
	}
	previousUID, present := registry.Data[string(group.ProcessGroupID)]
	if present && previousUID != string(pvc.UID) {
		return fmt.Errorf("PVC %s does not match the recorded UID", pvc.Name)
	}
	if present {
		return nil
	}
	registry.Data[string(group.ProcessGroupID)] = string(pvc.UID)
	return r.Update(ctx, registry)
}

func validateRecordedPVC(registry *corev1.ConfigMap, cluster *fdbv1beta2.FoundationDBCluster, groupID fdbv1beta2.ProcessGroupID, pvc *corev1.PersistentVolumeClaim) error {
	if registry == nil || registry.Data[string(groupID)] == "" {
		return fmt.Errorf("PVC %s has no retained UID record", pvc.Name)
	}
	if registry.Data[string(groupID)] != string(pvc.UID) || !metav1.IsControlledBy(pvc, cluster) {
		return fmt.Errorf("PVC %s does not match the recorded UID", pvc.Name)
	}
	if !pvc.DeletionTimestamp.IsZero() || !controllerutil.ContainsFinalizer(pvc, retainedPVCFinalizer) {
		return fmt.Errorf("PVC %s is deleting or lacks its retention finalizer", pvc.Name)
	}
	return nil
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
	registry, err := retainedPVCRegistry(ctx, r, cluster)
	if err != nil {
		return nil, err
	}
	foundRecords := make(map[string]bool)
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
		recorded := registry != nil && registry.Data[string(id)] != ""
		if !recorded {
			pendingRemoval := false
			for _, activeGroup := range cluster.Status.ProcessGroups {
				if activeGroup.ProcessGroupID == id && activeGroup.IsMarkedForRemoval() {
					pendingRemoval = true
					break
				}
			}
			if pendingRemoval {
				if !pvc.DeletionTimestamp.IsZero() {
					return nil, fmt.Errorf("retained PVC %s is already being deleted", pvc.Name)
				}
				if usedIDs[processClass] == nil {
					usedIDs[processClass] = map[int]bool{}
				}
				usedIDs[processClass][number] = true
				continue
			}
		}
		if err := validateRecordedPVC(registry, cluster, id, &pvc); err != nil {
			return nil, err
		}
		foundRecords[string(id)] = true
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
	if registry != nil {
		for groupID := range registry.Data {
			if !foundRecords[groupID] {
				active := false
				for _, group := range cluster.Status.ProcessGroups {
					if string(group.ProcessGroupID) == groupID {
						active = true
						break
					}
				}
				if active {
					continue
				}
				return nil, fmt.Errorf("recorded retained PVC for process group %s is missing or unmarked", groupID)
			}
		}
	}
	return candidates, nil
}
