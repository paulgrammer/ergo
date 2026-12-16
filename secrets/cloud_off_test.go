//go:build !(secrets_aws || secrets_cloud)

package secrets

import (
	"strings"
	"testing"
)

func TestCloud_NotBuilt(t *testing.T) {
	if _, err := NewAWS(AWSOptions{}); err == nil || strings.Contains(err.Error(), "-tags secrets_aws") == false {
		t.Errorf("NewAWS without its tag: %v", err)
	}
}
