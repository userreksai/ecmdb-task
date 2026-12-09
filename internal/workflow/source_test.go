package workflow

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestSourceOf(t *testing.T) {
	testCases := []struct {
		name      string
		requestID string
		want      Source
	}{
		{name: "自动化节点", requestID: "task:1:attempt:1", want: SourceWorkflow},
		{name: "通知脚本", requestID: "notify:abc", want: SourceNotify},
		{name: "脚本试运行", requestID: "dryrun:abc", want: SourceDryRun},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, SourceOf(tc.requestID))
		})
	}
}
