//go:build race

package mcp_test

import "time"

const execReviewLatencyBudget = 2500 * time.Millisecond
