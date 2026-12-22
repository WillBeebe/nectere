package tui

import (
	"encoding/json"
	"fmt"
	"net/url"
	"slices"
	"strings"

	"github.com/charmbracelet/lipgloss"
)

// View renders the complete Bubble Tea frame.
func (m *Model) View() string {
	if m.quitting {
		return "Closing Nectere Claude TUI…\n"
	}

	w := max(m.width, 40)
	h := max(m.height, 16)

	topBar := m.renderTopBar(w)
	footer := m.renderFooterBar(w)
	bodyH := max(h-lipgloss.Height(topBar)-lipgloss.Height(footer), 6)

	var body string
	if m.isSplitLayout() {
		leftW := (w * 60) / 100
		rightW := w - leftW
		leftPane := m.renderChatPane(leftW, bodyH)
		rightPane := m.renderInspectorPane(rightW, bodyH)
		body = lipgloss.JoinHorizontal(lipgloss.Top, leftPane, rightPane)
	} else if m.focus == PaneInspector {
		body = m.renderInspectorPane(w, bodyH)
	} else {
		body = m.renderChatPane(w, bodyH)
	}

	frame := lipgloss.JoinVertical(lipgloss.Left, topBar, body, footer)
	if m.activeModal != ModalNone {
		modal := m.renderModal(min(w-4, 88))
		return lipgloss.Place(w, h, lipgloss.Center, lipgloss.Center, modal,
			lipgloss.WithWhitespaceChars(" "),
			lipgloss.WithWhitespaceForeground(lipgloss.Color("236")),
		)
	}
	return frame
}

func (m *Model) renderTopBar(w int) string {
	s := m.styles
	convShort := firstNonEmptyStr(m.cfg.ConvID, m.cfg.SessionID, "new")
	if len(convShort) > 12 {
		convShort = convShort[:12]
	}

	parts := []string{
		s.StatusAccent.Render("NECTERE"),
		s.StatusPill.Render("conv:" + convShort),
	}

	modelTag := firstNonEmptyStr(m.cfg.Model, "default")
	if m.cfg.Effort != "" {
		modelTag += ":" + m.cfg.Effort
	}
	modelTag += " · " + firstNonEmptyStr(m.cfg.PermissionMode, "default")
	parts = append(parts, s.StatusPill.Render(modelTag))

	if m.swarmDetail != nil && m.swarmDetail.Swarm != nil {
		sw := m.swarmDetail.Swarm
		done, total := 0, len(sw.Tasks)
		if m.swarmDetail.EffectiveStats != nil {
			done = m.swarmDetail.EffectiveStats.Accepted
			total = m.swarmDetail.EffectiveStats.EffectiveTotal
		} else {
			for _, t := range sw.Tasks {
				if t != nil && t.Status == "accepted" {
					done++
				}
			}
		}
		swLabel := fmt.Sprintf("swarm:%s %d/%d", trimRunes(sw.SwarmID, 18), done, total)
		if !m.isActiveSwarmOwned() && m.pinnedSwarmID == "" {
			swLabel = fmt.Sprintf("swarm:%s (not owned) %d/%d", trimRunes(sw.SwarmID, 18), done, total)
		}
		parts = append(parts, s.StatusPill.Render(swLabel))
		attnCount := 0
		for _, a := range sw.Attention {
			if a.Pending {
				attnCount++
			}
		}
		if attnCount > 0 {
			parts = append(parts, s.StatusWarn.Render(fmt.Sprintf("ATTN:%d", attnCount)))
		}
	} else if m.activeSwarmID != "" {
		swLabel := "swarm:" + trimRunes(m.activeSwarmID, 18)
		if !m.isActiveSwarmOwned() && m.pinnedSwarmID == "" {
			swLabel += " (not owned)"
		}
		parts = append(parts, s.StatusPill.Render(swLabel))
	}

	sseBadge := "SSE:" + firstNonEmptyStr(m.eventStreamStat, "off")
	if m.eventStreamStat == "unauthorized" {
		parts = append(parts, s.StatusErr.Render(sseBadge))
	} else {
		parts = append(parts, s.StatusPill.Render(sseBadge))
	}

	wakeLabel := fmt.Sprintf("wakes:%d", len(m.wakeQueue))
	if m.cfg.NoWake {
		wakeLabel += " (no-wake)"
	}
	parts = append(parts, s.StatusPill.Render(wakeLabel))

	if len(m.promptQueue) > 0 {
		parts = append(parts, s.StatusPill.Render(fmt.Sprintf("queued:%d", len(m.promptQueue))))
	}

	if m.turnBusy {
		parts = append(parts, s.StatusWarn.Render(m.spinner.View()+" thinking"))
	}

	line := strings.Join(parts, " ")
	return s.StatusBar.Width(w).Render(line)
}

func (m *Model) renderFooterBar(w int) string {
	s := m.styles
	var left string
	if m.toast != "" {
		if m.toastIsErr {
			left = s.StatusErr.Render(" " + m.toast + " ")
		} else {
			left = s.Toast.Render(m.toast)
		}
	} else {
		modeHint := "split 60/40"
		if !m.isSplitLayout() {
			if m.focus == PaneInspector {
				modeHint = "inspector (Ctrl+B chat)"
			} else {
				modeHint = "chat (Ctrl+B inspector)"
			}
		}
		left = s.HelpBar.Render(fmt.Sprintf("%s · Ctrl+B switch pane · Ctrl+O toggle tool · Ctrl+C interrupt/2x exit · /help", modeHint))
	}
	var right string
	if m.totalCostUSD > 0 {
		right = s.Muted.Render(fmt.Sprintf("$%.4f", m.totalCostUSD))
	}
	if right == "" {
		return lipgloss.NewStyle().Width(w).Padding(0, 1).Render(left)
	}
	gap := max(w-lipgloss.Width(left)-lipgloss.Width(right)-2, 1)
	return lipgloss.NewStyle().Width(w).Padding(0, 1).Render(left + strings.Repeat(" ", gap) + right)
}

func (m *Model) renderChatPane(w, h int) string {
	s := m.styles
	boxStyle := s.PaneInactive
	if m.focus == PaneChat && m.activeModal == ModalNone {
		boxStyle = s.PaneActive
	}
	innerW := max(w-2, 16)
	innerH := max(h-2, 6)

	hdr := s.PaneHeader.Render("Claude Chat")
	if len(m.mcpServers) > 0 {
		var mcpParts []string
		for _, srv := range m.mcpServers {
			mcpParts = append(mcpParts, srv.Name+":"+srv.Status)
		}
		hdr += " " + s.Muted.Render("["+strings.Join(mcpParts, ", ")+"]")
	}

	composerBox := lipgloss.NewStyle().
		BorderTop(true).
		BorderStyle(lipgloss.NormalBorder()).
		BorderForeground(lipgloss.Color("238")).
		Width(innerW).
		Render(m.composer.View())

	vpH := max(innerH-lipgloss.Height(hdr)-lipgloss.Height(composerBox), 2)
	m.chatVP.Width = innerW
	m.chatVP.Height = vpH

	content := lipgloss.JoinVertical(lipgloss.Left, hdr, m.chatVP.View(), composerBox)
	return boxStyle.Width(innerW).Height(innerH).Render(content)
}

func (m *Model) renderInspectorPane(w, h int) string {
	s := m.styles
	boxStyle := s.PaneInactive
	if m.focus == PaneInspector && m.activeModal == ModalNone {
		boxStyle = s.PaneActive
	}
	innerW := max(w-2, 16)
	innerH := max(h-2, 6)

	tabs := []InspectorTab{TabSwarm, TabBoard, TabMesh, TabProofs}
	var tabBar []string
	for i, tb := range tabs {
		label := fmt.Sprintf("%d:%s", i+1, tb.Label())
		if tb == m.inspectorTab {
			tabBar = append(tabBar, s.TabActive.Render(label))
		} else {
			tabBar = append(tabBar, s.TabInactive.Render(label))
		}
	}
	tabLine := strings.Join(tabBar, " ")

	var hint string
	switch m.inspectorTab {
	case TabSwarm:
		hint = s.Muted.Render("↑↓ select · h hold · r resume · s skip · x cancel · k kill · f finish · a attn")
	case TabBoard:
		hint = s.Muted.Render("↑↓ scroll · r refresh · Board & Accords")
	case TabMesh:
		hint = s.Muted.Render("↑↓ scroll · r refresh · Comlink Mesh & Workspace Graph")
	case TabProofs:
		hint = s.Muted.Render("v verify proofs · ↑↓ member · Enter/t transcript")
	}

	vpH := max(innerH-lipgloss.Height(tabLine)-lipgloss.Height(hint)-1, 2)
	m.inspectorVP.Width = innerW
	m.inspectorVP.Height = vpH

	content := lipgloss.JoinVertical(lipgloss.Left, tabLine, hint, m.inspectorVP.View())
	return boxStyle.Width(innerW).Height(innerH).Render(content)
}

func (m *Model) refreshChatViewport(scrollToBottom bool) {
	if len(m.chatItems) == 0 {
		m.chatVP.SetContent(m.styles.Muted.Render("No messages yet. Type a prompt or /help below."))
		return
	}
	s := m.styles
	wrapW := max(m.chatVP.Width-2, 20)
	var b strings.Builder
	for i, it := range m.chatItems {
		if i > 0 {
			b.WriteByte('\n')
		}
		switch it.Kind {
		case ChatUser:
			b.WriteString(s.UserLabel.Render("You") + "\n")
			b.WriteString(wrapText(it.Text, wrapW) + "\n")
		case ChatAssistant:
			lbl := s.AssistantLabel.Render("Claude")
			if it.Streaming {
				lbl += " " + s.Muted.Render("(streaming…)")
			}
			b.WriteString(lbl + "\n")
			b.WriteString(wrapText(it.Text, wrapW) + "\n")
		case ChatThinking:
			glyph := "▾"
			if it.Collapsed {
				glyph = "▸"
			}
			b.WriteString(s.ThinkLabel.Render(fmt.Sprintf("%s Thinking (%d chars)", glyph, len(it.Text))) + "\n")
			if !it.Collapsed {
				b.WriteString(s.Muted.Render(wrapText(it.Text, wrapW)) + "\n")
			}
		case ChatTool:
			glyph := "▾"
			if it.Collapsed {
				glyph = "▸"
			}
			badge := s.BadgeWarn.Render("[" + firstNonEmptyStr(it.Status, "running") + "]")
			if it.Status == "completed" {
				badge = s.BadgeOK.Render("[ok]")
			} else if it.Status == "error" {
				badge = s.BadgeErr.Render("[err]")
			}
			summary := trimRunes(it.Text, max(wrapW-20, 20))
			header := fmt.Sprintf("%s Tool: %s %s", glyph, firstNonEmptyStr(it.ToolName, "tool"), badge)
			if summary != "" && it.Collapsed {
				header += " " + s.Muted.Render(summary)
			}
			b.WriteString(s.ToolHeader.Render(header) + "\n")
			if !it.Collapsed {
				var body strings.Builder
				if len(it.ToolInput) > 0 {
					if raw, err := json.MarshalIndent(it.ToolInput, "", "  "); err == nil {
						body.WriteString("Input:\n" + string(raw))
					}
				} else if it.Text != "" {
					body.WriteString("Input: " + it.Text)
				}
				if it.ToolOutput != "" {
					if body.Len() > 0 {
						body.WriteString("\n")
					}
					body.WriteString("Output:\n" + trimRunes(it.ToolOutput, 1200))
				}
				if body.Len() > 0 {
					b.WriteString(s.ToolBorder.Render(wrapText(body.String(), max(wrapW-4, 16))) + "\n")
				}
			}
		case ChatWake:
			b.WriteString(s.WakeBanner.Render(wrapText(it.Text, wrapW)) + "\n")
		case ChatSystem:
			b.WriteString(s.SystemNotice.Render("• "+wrapText(it.Text, max(wrapW-2, 16))) + "\n")
		case ChatError:
			b.WriteString(s.ErrorNotice.Render("✗ "+firstNonEmptyStr(it.Title, "Error")+": "+wrapText(it.Text, max(wrapW-10, 16))) + "\n")
		}
	}
	wasAtBottom := m.chatVP.AtBottom()
	m.chatVP.SetContent(b.String())
	if scrollToBottom || wasAtBottom {
		m.chatVP.GotoBottom()
	}
}

func (m *Model) refreshInspectorViewport() {
	var content string
	switch m.inspectorTab {
	case TabSwarm:
		content = m.renderSwarmTab()
	case TabBoard:
		content = m.renderBoardTab()
	case TabMesh:
		content = m.renderMeshTab()
	case TabProofs:
		content = m.renderProofsTab()
	}
	m.inspectorVP.SetContent(content)
}

func (m *Model) renderSwarmTab() string {
	s := m.styles
	if m.swarmDetail == nil || m.swarmDetail.Swarm == nil {
		if len(m.swarms) == 0 {
			return s.Muted.Render("No active swarm linked.\nUse /swarm <id> or initialize a swarm via nex_swarm_init.")
		}
		var b strings.Builder
		b.WriteString(s.PaneHeader.Render("Known Swarms") + "\n")
		for _, sw := range m.swarms {
			ownerTag := ""
			if cid := strings.TrimSpace(m.cfg.ConvID); cid != "" && strings.TrimSpace(sw.CoordinatorConvID) != "" {
				if strings.TrimSpace(sw.CoordinatorConvID) == cid {
					ownerTag = " [this session]"
				} else {
					ownerTag = " [not owned]"
				}
			}
			if sw.Outcome != "" {
				fmt.Fprintf(&b, "- %s (%s)%s %s\n", sw.SwarmID, sw.Status, ownerTag, sw.Outcome)
				continue
			}
			fmt.Fprintf(&b, "- %s (%s)%s %d/%d tasks\n", sw.SwarmID, sw.Status, ownerTag, sw.AcceptedTasks, max(sw.EffectiveTaskCount, sw.TaskCount))
		}
		return b.String()
	}

	sw := m.swarmDetail.Swarm
	var b strings.Builder
	titleLine := fmt.Sprintf("%s  %s", s.PaneHeader.Render(firstNonEmptyStr(sw.Title, sw.SwarmID)), s.BadgeInfo.Render(sw.Status))
	if !m.isActiveSwarmOwned() {
		titleLine += "  " + s.BadgeWarn.Render("not owned")
	}
	b.WriteString(titleLine + "\n")
	if !m.isActiveSwarmOwned() && m.pinnedSwarmID == "" {
		b.WriteString(s.Muted.Render("Fallback swarm from another session (auto-switches once this session starts a swarm; /swarm <id> to pin).") + "\n")
	}
	wrapWidth := max(m.inspectorVP.Width-2, 20)
	outcome := m.swarmDetail.Outcome
	current := outcome != nil && outcome.Version == 1 && outcome.ViewRevision == sw.BoardSeq && outcome.Text != ""
	if current {
		b.WriteString(wrapText(outcome.Text, wrapWidth) + "\n")
	} else {
		b.WriteString(s.Muted.Render(wrapText("No current outcome available. Verification and delivery are unknown.", wrapWidth)) + "\n")
	}
	fmt.Fprintf(&b, "%s\n", s.Muted.Render(sw.SwarmID+" · policy="+firstNonEmptyStr(sw.PermissionPolicy, "yolo")))
	if !current && sw.GoalPurpose != "" {
		fmt.Fprintf(&b, "%s\n", wrapText(sw.GoalPurpose, max(m.inspectorVP.Width-2, 20)))
	}
	if es := m.swarmDetail.EffectiveStats; es != nil {
		fmt.Fprintf(&b, "Tasks: %d/%d accepted · %d active · %d blocked · %d failed · %d skipped\n",
			es.Accepted, es.EffectiveTotal, es.Active, es.Blocked, es.Failed, es.Skipped)
	}
	if sw.Budget != nil && sw.Budget.MaxTokens > 0 {
		fmt.Fprintf(&b, "Budget: %d / %d tokens\n", sw.Budget.UsedTokens, sw.Budget.MaxTokens)
	}
	if len(m.swarmDetail.OrphanHints) > 0 {
		fmt.Fprintf(&b, "%s\n", s.BadgeWarn.Render(fmt.Sprintf("Orphan hints: %d", len(m.swarmDetail.OrphanHints))))
	}

	var pendingAttn int
	for _, a := range sw.Attention {
		if a.Pending {
			pendingAttn++
		}
	}
	if current {
		pendingAttn = outcome.AttentionCount
	}
	if pendingAttn > 0 {
		b.WriteString(s.StatusWarn.Render(fmt.Sprintf(" %d pending attention (press 'a') ", pendingAttn)) + "\n")
	}

	cursor := 0
	b.WriteString("\n" + s.PaneHeader.Render("Tasks") + "\n")
	tasks := m.sortedTaskNames()
	if len(tasks) == 0 {
		b.WriteString(s.Muted.Render("  (no tasks)") + "\n")
	}
	for _, name := range tasks {
		t := sw.Tasks[name]
		if t == nil {
			continue
		}
		line := fmt.Sprintf("  %s [%s]", t.Name, t.Status)
		if t.Assignee != "" {
			line += " @" + t.Assignee
		}
		if len(t.OwnedPaths) > 0 {
			line += " (" + strings.Join(t.OwnedPaths, ",") + ")"
		}
		if cursor == m.swarmCursor {
			b.WriteString(s.RowSelected.Render(">"+line[1:]) + "\n")
		} else {
			b.WriteString(s.RowNormal.Render(line) + "\n")
		}
		cursor++
	}

	b.WriteString("\n" + s.PaneHeader.Render("Members") + "\n")
	members := m.sortedSwarmMembers()
	if len(members) == 0 {
		b.WriteString(s.Muted.Render("  (no members)") + "\n")
	}
	for _, mem := range members {
		mdl := firstNonEmptyStr(mem.ModelLabel, mem.ModelRequested, mem.ModelEnum)
		line := fmt.Sprintf("  @%s (%s · %s)", mem.Name, mem.Role, mem.State)
		if mdl != "" {
			line += " [" + mdl + "]"
		}
		if mem.Worktree != nil && mem.Worktree.Branch != "" {
			line += " {" + mem.Worktree.Branch + "}"
		}
		if cursor == m.swarmCursor {
			b.WriteString(s.RowSelected.Render(">"+line[1:]) + "\n")
		} else {
			b.WriteString(s.RowNormal.Render(line) + "\n")
		}
		cursor++
	}
	return b.String()
}

func (m *Model) renderBoardTab() string {
	s := m.styles
	var b strings.Builder
	if m.swarmDetail != nil && m.swarmDetail.Swarm != nil {
		sw := m.swarmDetail.Swarm
		b.WriteString(s.PaneHeader.Render("Accords") + "\n")
		if len(sw.Accords) == 0 {
			b.WriteString(s.Muted.Render("  (no accords)") + "\n")
		} else {
			ids := slices.Clone(sw.AccordOrder)
			if len(ids) == 0 {
				for id := range sw.Accords {
					ids = append(ids, id)
				}
				slices.Sort(ids)
			}
			for _, id := range ids {
				ac := sw.Accords[id]
				if ac == nil {
					continue
				}
				winner := ""
				if ac.Outcome != nil && ac.Outcome.WinningOptionID != "" {
					winner = " -> " + ac.Outcome.WinningOptionID
				}
				fmt.Fprintf(&b, "  • %s [%s · %s] ballots=%d vetoes=%d%s\n",
					ac.GateID, ac.Phase, ac.Privacy, len(ac.Ballots), len(ac.Vetoes), winner)
				if ac.Purpose != "" {
					fmt.Fprintf(&b, "    %s\n", s.Muted.Render(trimRunes(ac.Purpose, 72)))
				}
			}
		}
		b.WriteByte('\n')
	}

	b.WriteString(s.PaneHeader.Render("Two-Plane Board") + "\n")
	if m.board == nil || len(m.board.Entries) == 0 {
		b.WriteString(s.Muted.Render("  (no board entries loaded)") + "\n")
	} else {
		for _, e := range m.board.Entries {
			tag := e.Kind
			if e.Action != "" {
				tag += "/" + e.Action
			}
			ch := ""
			if e.Channel != "" {
				ch = " #" + e.Channel
			}
			taskTag := ""
			if e.TaskName != "" {
				taskTag = " (" + e.TaskName + ")"
			}
			fmt.Fprintf(&b, "#%d [%s] @%s%s%s:\n  %s\n",
				e.Seq, tag, e.Author, ch, taskTag, trimRunes(e.Text, 120))
		}
	}

	if len(m.blackboard) > 0 {
		b.WriteString("\n" + s.PaneHeader.Render("Blackboard") + "\n")
		for _, bb := range m.blackboard {
			fmt.Fprintf(&b, "  • [%s/%s] %s (%s)\n", bb.Kind, bb.Domain, bb.Title, bb.Status)
		}
	}
	return b.String()
}

func (m *Model) renderMeshTab() string {
	s := m.styles
	var b strings.Builder

	b.WriteString(s.PaneHeader.Render("Comlink Federation Peers") + "\n")
	if m.meshPeers == nil {
		b.WriteString(s.Muted.Render("  (federation status unavailable)") + "\n")
	} else if !m.meshPeers.Configured {
		b.WriteString(s.Muted.Render("  Comlink federation not configured (0 peers)") + "\n")
	} else {
		fmt.Fprintf(&b, "  Self: %s (%s) · %d/%d eligible · dual_lane=%v · local_free=%d/%d\n",
			firstNonEmptyStr(m.meshPeers.HostLabel, m.meshPeers.SelfNumber, "local"),
			trimRunes(m.meshPeers.SelfNumber, 12),
			m.meshPeers.EligibleCount, m.meshPeers.Count, m.meshPeers.DualLaneEnabled,
			m.meshPeers.LocalFreeSlots, m.meshPeers.LocalMaxWorkers)
		for _, p := range m.meshPeers.Peers {
			elig := s.BadgeOK.Render("eligible")
			if !p.Eligible {
				elig = s.BadgeWarn.Render(firstNonEmptyStr(p.IneligibleReason, "ineligible"))
			}
			label := firstNonEmptyStr(p.HostLabel, p.PeerShortID, p.PeerNumber)
			fmt.Fprintf(&b, "  • %s [%s] %s score=%d slots=%d/%d hosts=%v\n",
				label, p.State, elig, p.Score, p.FreeSlots, p.MaxLocalWorkers, p.HostKinds)
		}
	}

	b.WriteString("\n" + s.PaneHeader.Render("Workspace Graph") + "\n")
	if m.wsGraph == nil || m.wsGraph.WSKey == "" {
		b.WriteString(s.Muted.Render("  (no active workspace graph)") + "\n")
		return b.String()
	}
	g := m.wsGraph
	fmt.Fprintf(&b, "  Repo: %s (%s @ %s) · bus_seq=%d dirty=%v\n",
		firstNonEmptyStr(g.RepoName, g.WSKey), g.Branch, trimRunes(g.HeadSHA, 8), g.BusSeq, g.DirtyUnmerged)
	for _, sw := range g.Swarms {
		fmt.Fprintf(&b, "  • Swarm %s [%s] %d/%d tasks (%d%%) branch=%s\n",
			firstNonEmptyStr(sw.Title, sw.SwarmID), sw.Status, sw.DoneTasks, sw.TotalTasks, sw.EffectivePct, sw.Branch)
	}
	for _, solo := range g.Solos {
		fmt.Fprintf(&b, "  • Solo %s (%s) branch=%s paths=%d\n", solo.Label, solo.ConvID, solo.Branch, len(solo.ClaimedPaths))
	}
	for _, rem := range g.Remotes {
		fmt.Fprintf(&b, "  • Remote %s (%s) branch=%s kind=%s\n", rem.HostLabel, rem.PeerPrefix, rem.Branch, rem.Kind)
	}
	for _, ov := range g.Overlaps {
		fmt.Fprintf(&b, "  ! Overlap %s owners=%v\n", ov.Path, ov.Owners)
	}
	return b.String()
}

func (m *Model) renderProofsTab() string {
	s := m.styles
	var b strings.Builder

	b.WriteString(s.PaneHeader.Render("Cryptographic Proofs") + "\n")
	if m.proofReport == nil {
		b.WriteString(s.Muted.Render("  Press 'v' to run offline verification (POST /api/swarms/{id}/verify).") + "\n")
	} else {
		pr := m.proofReport
		allBadge := s.BadgeOK.Render("ALL VERIFIED")
		if !pr.AllVerified {
			allBadge = s.BadgeErr.Render("VERIFICATION FAILED")
		}
		fmt.Fprintf(&b, "  %s · checked=%d · goal=%v sod=%v epoch=%v deleg=%v\n",
			allBadge, pr.TotalChecked, pr.GoalPlanVerified, pr.CausalSoDVerified, pr.EpochChainVerified, pr.DelegationVerified)
		for _, it := range pr.Items {
			mark := s.BadgeOK.Render("✓")
			if !it.Verified {
				mark = s.BadgeErr.Render("✗")
			}
			fmt.Fprintf(&b, "  %s [%s] %s outcome=%s artifacts=%d", mark, it.Kind, it.Name, it.Outcome, it.Artifacts)
			if it.Sealed {
				b.WriteString(" [sealed]")
			}
			if it.Error != "" {
				b.WriteString(" err=" + it.Error)
			}
			b.WriteByte('\n')
		}
	}

	b.WriteString("\n" + s.PaneHeader.Render("Member Transcripts") + "\n")
	members := m.sortedSwarmMembers()
	if len(members) == 0 {
		b.WriteString(s.Muted.Render("  (no swarm members)") + "\n")
		return b.String()
	}
	for i, mem := range members {
		line := fmt.Sprintf("  @%s (%s) %s", mem.Name, mem.Role, trimRunes(mem.ConversationID, 16))
		if i == m.memberCursor {
			b.WriteString(s.RowSelected.Render(">"+line[1:]) + "\n")
		} else {
			b.WriteString(s.RowNormal.Render(line) + "\n")
		}
	}

	if m.selectedConvID != "" {
		if tr := m.transcripts[m.selectedConvID]; tr != nil {
			fmt.Fprintf(&b, "\n%s (%s · %d items)\n", s.PaneHeader.Render("Transcript: "+firstNonEmptyStr(tr.Title, tr.ConversationID)), tr.Driver, len(tr.Items))
			for _, it := range tr.Items {
				lbl := firstNonEmptyStr(it.Role, it.Kind, "event")
				if it.ToolName != "" {
					lbl += ":" + it.ToolName
				}
				fmt.Fprintf(&b, "  [%s] %s\n", lbl, trimRunes(it.Text, 120))
			}
		}
	}
	return b.String()
}

func (m *Model) renderModal(maxW int) string {
	s := m.styles
	innerW := max(maxW-6, 30)

	switch m.activeModal {
	case ModalCanUseTool:
		if len(m.controlQueue) == 0 {
			return ""
		}
		ev := m.controlQueue[0]
		var b strings.Builder
		b.WriteString(s.ModalTitle.Render("Tool Permission Request (can_use_tool)") + "\n\n")
		fmt.Fprintf(&b, "Tool: %s\n", s.BadgeWarn.Render(ev.ToolName))
		if ev.BlockedPath != "" {
			fmt.Fprintf(&b, "Blocked Path: %s\n", ev.BlockedPath)
		}
		if ev.DecisionReason != "" {
			fmt.Fprintf(&b, "Reason: %s\n", wrapText(ev.DecisionReason, innerW))
		}
		if len(ev.ToolInput) > 0 {
			if raw, err := json.MarshalIndent(ev.ToolInput, "", "  "); err == nil {
				b.WriteString("\nInput:\n" + wrapText(trimRunes(string(raw), 600), innerW) + "\n")
			}
		} else if ev.Text != "" {
			b.WriteString("\nInput: " + wrapText(ev.Text, innerW) + "\n")
		}
		b.WriteByte('\n')
		btns := []string{
			renderModalBtn(s, "[y] Allow", m.modalBtnIdx == 0),
			renderModalBtn(s, "[s] Allow for Session", m.modalBtnIdx == 1),
			renderModalBtn(s, "[n] Deny", m.modalBtnIdx == 2),
		}
		b.WriteString(strings.Join(btns, "  "))
		return s.ModalBox.Width(maxW).Render(b.String())

	case ModalStopGuard:
		var b strings.Builder
		b.WriteString(s.ModalTitle.Render("Active Swarm Work Guard (Stop Hook)") + "\n\n")
		b.WriteString(wrapText(m.stopGuardReason, innerW) + "\n\n")
		btns := []string{
			renderModalBtn(s, "[n] Stay", m.modalBtnIdx == 0),
			renderModalBtn(s, "[y] Force Quit", m.modalBtnIdx == 1),
		}
		b.WriteString(strings.Join(btns, "  "))
		return s.ModalBox.Width(maxW).Render(b.String())

	case ModalAttention:
		ev := m.pendingAttention
		if ev == nil {
			return ""
		}
		var b strings.Builder
		b.WriteString(s.ModalTitle.Render(fmt.Sprintf("Swarm Attention (%s · @%s)", ev.Kind, ev.MemberName)) + "\n\n")
		if ev.Summary != "" {
			b.WriteString(wrapText(ev.Summary, innerW) + "\n")
		}
		if ev.Detail != "" {
			b.WriteString(s.Muted.Render(wrapText(ev.Detail, innerW)) + "\n")
		}
		if len(ev.Questions) == 0 {
			b.WriteString("\nNote (Tab to edit): " + m.attnInput.View() + "\n\n")
			b.WriteString(s.BtnActive.Render("[y] Approve") + "  " + s.BtnInactive.Render("[n] Deny") + "  " + s.Muted.Render("[Esc] Dismiss"))
		} else if m.attnQIdx < len(ev.Questions) {
			q := ev.Questions[m.attnQIdx]
			fmt.Fprintf(&b, "\nQuestion %d/%d:\n%s\n", m.attnQIdx+1, len(ev.Questions), wrapText(q.Question, innerW))
			ans := m.attnAnswers[m.attnQIdx]
			for i, opt := range q.Options {
				mark := "[ ]"
				if slices.Contains(ans.SelectedOptionIDs, opt.ID) {
					mark = "[x]"
				}
				fmt.Fprintf(&b, "  %d) %s %s\n", i+1, mark, opt.Text)
			}
			b.WriteString("\nWrite-in (Tab to edit): " + m.attnInput.View() + "\n\n")
			b.WriteString(s.Muted.Render("1-9 select option · Enter next/submit · Esc dismiss"))
		}
		return s.ModalBox.Width(maxW).Render(b.String())
	}
	return ""
}

func renderModalBtn(s uiStyles, label string, active bool) string {
	if active {
		return s.BtnActive.Render(label)
	}
	return s.BtnInactive.Render(label)
}

func (m *Model) statusBadge(status string) string {
	switch strings.ToLower(status) {
	case "active", "accepted", "completed":
		return m.styles.BadgeOK.Render(status)
	case "waiting_hold", "reported", "reviewed", "open":
		return m.styles.BadgeWarn.Render(status)
	case "failed", "rejected", "killed", "cancelled":
		return m.styles.BadgeErr.Render(status)
	default:
		return m.styles.BadgeInfo.Render(status)
	}
}

func wrapText(text string, width int) string {
	if width <= 0 || text == "" {
		return text
	}
	lines := strings.Split(text, "\n")
	var out []string
	for _, line := range lines {
		r := []rune(line)
		if len(r) <= width {
			out = append(out, line)
			continue
		}
		link := urlToken(line)
		for len(r) > width {
			out = append(out, hyperlink(link, string(r[:width])))
			r = r[width:]
		}
		if len(r) > 0 {
			out = append(out, hyperlink(link, string(r)))
		}
	}
	return strings.Join(out, "\n")
}

// urlToken returns line when it is a single OSC-8-safe http(s) URL, else "".
// OSC 8 requires printable ASCII without whitespace or C0/C1 control bytes
// (such as BEL \x07, ESC \x1b, CR \r, DEL \x7f, or 8-bit ST/OSC) so untrusted
// text wrapped by wrapText cannot break out of or inject terminal escapes.
func urlToken(line string) string {
	if !strings.HasPrefix(line, "http://") && !strings.HasPrefix(line, "https://") {
		return ""
	}
	for i := 0; i < len(line); i++ {
		if line[i] < 0x21 || line[i] > 0x7e {
			return ""
		}
	}
	u, err := url.Parse(line)
	if err != nil || u.Host == "" {
		return ""
	}
	return line
}

// hyperlink wraps text in an OSC 8 link to rawURL so every hard-wrapped piece
// of a long URL opens the full URL instead of only its first line.
func hyperlink(rawURL, text string) string {
	safeURL := urlToken(rawURL)
	if safeURL == "" {
		return text
	}
	return "\x1b]8;;" + safeURL + "\x1b\\" + text + "\x1b]8;;\x1b\\"
}
