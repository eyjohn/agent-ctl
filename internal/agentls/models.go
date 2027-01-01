package agentls

import (
	"regexp"
	"strconv"
	"strings"
)

var placeholderModelRe = regexp.MustCompile(`^MODEL_PLACEHOLDER_M(\d+)$`)

var runningCascadeStatuses = map[string]struct{}{
	"CASCADE_RUN_STATUS_RUNNING":   {},
	"CASCADE_RUN_STATUS_BUSY":      {},
	"CASCADE_RUN_STATUS_CANCELING": {},
}

// IsRunningCascadeStatus reports whether a cascade run status represents active work.
func IsRunningCascadeStatus(status string) bool {
	_, ok := runningCascadeStatuses[status]
	return ok
}

// ModelEnumToInt converts an exa.codeium_common_pb.Model enum string to its protobuf integer.
func ModelEnumToInt(modelEnum string) int {
	cleaned := strings.TrimSpace(modelEnum)
	if cleaned == "" || cleaned == "MODEL_UNSPECIFIED" {
		return 0
	}
	if m := placeholderModelRe.FindStringSubmatch(cleaned); len(m) == 2 {
		n, err := strconv.Atoi(m[1])
		if err != nil {
			return 0
		}
		return 1000 + n
	}
	if isAllDigits(cleaned) {
		n, err := strconv.Atoi(cleaned)
		if err != nil {
			return 0
		}
		return n
	}
	return 0
}

func isAllDigits(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}
