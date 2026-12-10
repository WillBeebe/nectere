//go:build !race

package mcp_test

import "time"

const execReviewLatencyBudget = 500 * time.Millisecond
