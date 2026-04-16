package kube

import (
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
)

func TestBuildServerJob(t *testing.T) {
	t.Run("ttl enabled", func(t *testing.T) {
		f := &Flags{
			serverImage:            "ghcr.io/knight42/krelay-server:v0.0.4",
			serverTTLAfterFinished: 120,
		}

		job, err := f.buildServerJob()
		require.NoError(t, err)
		require.Equal(t, int32(120), *job.Spec.TTLSecondsAfterFinished)
		require.Equal(t, int32(0), *job.Spec.BackoffLimit)
		require.Equal(t, corev1.RestartPolicyNever, job.Spec.Template.Spec.RestartPolicy)
		require.Len(t, job.Spec.Template.Spec.Containers, 1)
		require.Equal(t, f.serverImage, job.Spec.Template.Spec.Containers[0].Image)
	})

	t.Run("ttl disabled", func(t *testing.T) {
		f := &Flags{serverTTLAfterFinished: 0}

		job, err := f.buildServerJob()
		require.NoError(t, err)
		require.Nil(t, job.Spec.TTLSecondsAfterFinished)
	})
}
