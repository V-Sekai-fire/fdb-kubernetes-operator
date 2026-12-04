package controllers

import (
	"context"

	fdbv1beta2 "github.com/FoundationDB/fdb-kubernetes-operator/v2/api/v1beta2"
	"github.com/FoundationDB/fdb-kubernetes-operator/v2/internal"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrlClient "sigs.k8s.io/controller-runtime/pkg/client"
)

var _ = Describe("retained PVCs", func() {
	var cluster *fdbv1beta2.FoundationDBCluster
	var group *fdbv1beta2.ProcessGroupStatus
	var pvc *corev1.PersistentVolumeClaim
	ctx := context.Background()

	BeforeEach(func() {
		cluster = internal.CreateDefaultCluster()
		cluster.Annotations = map[string]string{retainPVCsAnnotation: "true"}
		Expect(k8sClient.Create(ctx, cluster)).To(Succeed())
		group = fdbv1beta2.NewProcessGroupStatus("storage-42", fdbv1beta2.ProcessClassStorage, nil)
		var err error
		pvc, err = internal.GetPvc(cluster, group)
		Expect(err).NotTo(HaveOccurred())
		pvc.OwnerReferences = []metav1.OwnerReference{
			*metav1.NewControllerRef(cluster, fdbv1beta2.SchemeGroupVersion.WithKind("FoundationDBCluster")),
		}
		pvc.Status.Phase = corev1.ClaimBound
		Expect(k8sClient.Create(ctx, pvc)).To(Succeed())
	})

	It("preserves shrink intent through exclusion and reuses the same claim", func() {
		group.UpdateCondition(fdbv1beta2.RetainPVCOnShrink, true)
		group.MarkForRemoval()
		group.SetExclude()
		Expect(group.GetCondition(fdbv1beta2.RetainPVCOnShrink)).NotTo(BeNil())
		Expect(removeProcessGroup(ctx, clusterReconciler, cluster, group)).To(Succeed())
		included, err := confirmRemoval(ctx, globalControllerLogger, clusterReconciler, cluster, group)
		Expect(err).NotTo(HaveOccurred())
		Expect(included).To(BeTrue())

		status := &fdbv1beta2.FoundationDBClusterStatus{}
		Expect(refreshProcessGroupStatus(ctx, clusterReconciler, globalControllerLogger, cluster, status)).To(Succeed())
		Expect(status.ProcessGroups).To(BeEmpty())
		used := map[fdbv1beta2.ProcessClass]map[int]bool{}
		candidates, err := retainedProcessGroups(ctx, clusterReconciler, cluster, used, nil, true, nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(candidates[fdbv1beta2.ProcessClassStorage]).To(Equal([]fdbv1beta2.ProcessGroupID{group.ProcessGroupID}))
		Expect(used[fdbv1beta2.ProcessClassStorage][42]).To(BeTrue())
	})

	It("quarantines replacements and reserves their IDs", func() {
		group.MarkForRemoval()
		Expect(removeProcessGroup(ctx, clusterReconciler, cluster, group)).To(Succeed())
		used := map[fdbv1beta2.ProcessClass]map[int]bool{}
		candidates, err := retainedProcessGroups(ctx, clusterReconciler, cluster, used, nil, true, nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(candidates).To(BeEmpty())
		Expect(used[fdbv1beta2.ProcessClassStorage][42]).To(BeTrue())
	})

	It("fails closed when a retained claim is missing", func() {
		group.UpdateCondition(fdbv1beta2.RetainPVCOnShrink, true)
		Expect(k8sClient.Delete(ctx, pvc)).To(Succeed())
		Expect(removeProcessGroup(ctx, clusterReconciler, cluster, group)).NotTo(Succeed())
		_, err := confirmRemoval(ctx, globalControllerLogger, clusterReconciler, cluster, group)
		Expect(err).To(MatchError(ContainSubstring("is missing")))
	})

	It("rejects reuse when the claim is excluded or its spec is incompatible", func() {
		group.UpdateCondition(fdbv1beta2.RetainPVCOnShrink, true)
		Expect(removeProcessGroup(ctx, clusterReconciler, cluster, group)).To(Succeed())
		_, err := retainedProcessGroups(ctx, clusterReconciler, cluster,
			map[fdbv1beta2.ProcessClass]map[int]bool{}, map[fdbv1beta2.ProcessGroupID]fdbv1beta2.None{group.ProcessGroupID: {}}, true, nil)
		Expect(err).To(MatchError(ContainSubstring("is excluded")))

		Expect(k8sClient.Get(ctx, ctrlClient.ObjectKeyFromObject(pvc), pvc)).To(Succeed())
		pvc.Annotations[fdbv1beta2.LastSpecKey] = "incompatible"
		Expect(k8sClient.Update(ctx, pvc)).To(Succeed())
		_, err = retainedProcessGroups(ctx, clusterReconciler, cluster,
			map[fdbv1beta2.ProcessClass]map[int]bool{}, nil, true, nil)
		Expect(err).To(MatchError(ContainSubstring("does not match")))
	})

	It("rejects a claim referenced by another Pod", func() {
		group.UpdateCondition(fdbv1beta2.RetainPVCOnShrink, true)
		Expect(removeProcessGroup(ctx, clusterReconciler, cluster, group)).To(Succeed())
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "other-pod", Namespace: cluster.Namespace},
			Spec: corev1.PodSpec{Volumes: []corev1.Volume{{
				Name: "data", VolumeSource: corev1.VolumeSource{
					PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: pvc.Name},
				},
			}}},
		}
		Expect(k8sClient.Create(ctx, pod)).To(Succeed())
		_, err := retainedProcessGroups(ctx, clusterReconciler, cluster,
			map[fdbv1beta2.ProcessClass]map[int]bool{}, nil, true, nil)
		Expect(err).To(MatchError(ContainSubstring("references it")))
	})

	It("rejects a modified claim even if its old spec hash remains", func() {
		group.UpdateCondition(fdbv1beta2.RetainPVCOnShrink, true)
		Expect(removeProcessGroup(ctx, clusterReconciler, cluster, group)).To(Succeed())
		Expect(k8sClient.Get(ctx, ctrlClient.ObjectKeyFromObject(pvc), pvc)).To(Succeed())
		pvc.Spec.AccessModes = []corev1.PersistentVolumeAccessMode{corev1.ReadOnlyMany}
		Expect(k8sClient.Update(ctx, pvc)).To(Succeed())
		_, err := retainedProcessGroups(ctx, clusterReconciler, cluster,
			map[fdbv1beta2.ProcessClass]map[int]bool{}, nil, true, nil)
		Expect(err).To(MatchError(ContainSubstring("modified PVC spec")))
	})

	It("keeps upstream deletion behavior when retention is disabled", func() {
		delete(cluster.Annotations, retainPVCsAnnotation)
		Expect(removeProcessGroup(ctx, clusterReconciler, cluster, group)).To(Succeed())
		Expect(k8sClient.Get(ctx, ctrlClient.ObjectKeyFromObject(pvc), pvc)).NotTo(Succeed())
	})
})
