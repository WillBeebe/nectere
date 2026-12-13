package tui

import "github.com/charmbracelet/lipgloss"

type uiStyles struct {
	AppBg        lipgloss.Style
	StatusBar    lipgloss.Style
	StatusPill   lipgloss.Style
	StatusAccent lipgloss.Style
	StatusWarn   lipgloss.Style
	StatusErr    lipgloss.Style

	PaneActive   lipgloss.Style
	PaneInactive lipgloss.Style
	PaneHeader   lipgloss.Style

	TabActive   lipgloss.Style
	TabInactive lipgloss.Style

	UserLabel      lipgloss.Style
	AssistantLabel lipgloss.Style
	ThinkLabel     lipgloss.Style
	ToolHeader     lipgloss.Style
	ToolBorder     lipgloss.Style
	WakeBanner     lipgloss.Style
	SystemNotice   lipgloss.Style
	ErrorNotice    lipgloss.Style

	RowSelected lipgloss.Style
	RowNormal   lipgloss.Style
	BadgeOK     lipgloss.Style
	BadgeWarn   lipgloss.Style
	BadgeErr    lipgloss.Style
	BadgeInfo   lipgloss.Style
	BadgeMuted  lipgloss.Style

	ModalBox    lipgloss.Style
	ModalTitle  lipgloss.Style
	ModalWarn   lipgloss.Style
	BtnActive   lipgloss.Style
	BtnInactive lipgloss.Style
	Toast       lipgloss.Style
	HelpBar     lipgloss.Style
	Muted       lipgloss.Style
}

func defaultStyles() uiStyles {
	return uiStyles{
		AppBg: lipgloss.NewStyle(),
		StatusBar: lipgloss.NewStyle().
			Background(lipgloss.Color("235")).
			Foreground(lipgloss.Color("252")).
			Padding(0, 1),
		StatusPill: lipgloss.NewStyle().
			Background(lipgloss.Color("238")).
			Foreground(lipgloss.Color("255")).
			Padding(0, 1),
		StatusAccent: lipgloss.NewStyle().
			Background(lipgloss.Color("33")).
			Foreground(lipgloss.Color("231")).
			Bold(true).
			Padding(0, 1),
		StatusWarn: lipgloss.NewStyle().
			Background(lipgloss.Color("214")).
			Foreground(lipgloss.Color("232")).
			Bold(true).
			Padding(0, 1),
		StatusErr: lipgloss.NewStyle().
			Background(lipgloss.Color("196")).
			Foreground(lipgloss.Color("231")).
			Bold(true).
			Padding(0, 1),

		PaneActive: lipgloss.NewStyle().
			Border(lipgloss.RoundedBorder()).
			BorderForeground(lipgloss.Color("39")),
		PaneInactive: lipgloss.NewStyle().
			Border(lipgloss.RoundedBorder()).
			BorderForeground(lipgloss.Color("240")),
		PaneHeader: lipgloss.NewStyle().
			Bold(true).
			Foreground(lipgloss.Color("39")),

		TabActive: lipgloss.NewStyle().
			Bold(true).
			Foreground(lipgloss.Color("231")).
			Background(lipgloss.Color("33")).
			Padding(0, 1),
		TabInactive: lipgloss.NewStyle().
			Foreground(lipgloss.Color("245")).
			Background(lipgloss.Color("236")).
			Padding(0, 1),

		UserLabel: lipgloss.NewStyle().
			Bold(true).
			Foreground(lipgloss.Color("75")),
		AssistantLabel: lipgloss.NewStyle().
			Bold(true).
			Foreground(lipgloss.Color("42")),
		ThinkLabel: lipgloss.NewStyle().
			Italic(true).
			Foreground(lipgloss.Color("244")),
		ToolHeader: lipgloss.NewStyle().
			Bold(true).
			Foreground(lipgloss.Color("214")),
		ToolBorder: lipgloss.NewStyle().
			BorderLeft(true).
			BorderStyle(lipgloss.ThickBorder()).
			BorderForeground(lipgloss.Color("214")).
			PaddingLeft(1),
		WakeBanner: lipgloss.NewStyle().
			Bold(true).
			Foreground(lipgloss.Color("213")).
			Background(lipgloss.Color("236")).
			Padding(0, 1),
		SystemNotice: lipgloss.NewStyle().
			Foreground(lipgloss.Color("111")),
		ErrorNotice: lipgloss.NewStyle().
			Bold(true).
			Foreground(lipgloss.Color("196")),

		RowSelected: lipgloss.NewStyle().
			Background(lipgloss.Color("238")).
			Foreground(lipgloss.Color("255")).
			Bold(true),
		RowNormal: lipgloss.NewStyle().
			Foreground(lipgloss.Color("252")),
		BadgeOK: lipgloss.NewStyle().
			Foreground(lipgloss.Color("42")).
			Bold(true),
		BadgeWarn: lipgloss.NewStyle().
			Foreground(lipgloss.Color("214")).
			Bold(true),
		BadgeErr: lipgloss.NewStyle().
			Foreground(lipgloss.Color("196")).
			Bold(true),
		BadgeInfo: lipgloss.NewStyle().
			Foreground(lipgloss.Color("39")).
			Bold(true),
		BadgeMuted: lipgloss.NewStyle().
			Foreground(lipgloss.Color("243")),

		ModalBox: lipgloss.NewStyle().
			Border(lipgloss.DoubleBorder()).
			BorderForeground(lipgloss.Color("214")).
			Background(lipgloss.Color("235")).
			Foreground(lipgloss.Color("255")).
			Padding(1, 2),
		ModalTitle: lipgloss.NewStyle().
			Bold(true).
			Foreground(lipgloss.Color("214")),
		ModalWarn: lipgloss.NewStyle().
			Foreground(lipgloss.Color("196")).
			Bold(true),
		BtnActive: lipgloss.NewStyle().
			Bold(true).
			Foreground(lipgloss.Color("232")).
			Background(lipgloss.Color("39")).
			Padding(0, 1),
		BtnInactive: lipgloss.NewStyle().
			Foreground(lipgloss.Color("252")).
			Background(lipgloss.Color("238")).
			Padding(0, 1),
		Toast: lipgloss.NewStyle().
			Foreground(lipgloss.Color("232")).
			Background(lipgloss.Color("117")).
			Padding(0, 1),
		HelpBar: lipgloss.NewStyle().
			Foreground(lipgloss.Color("245")),
		Muted: lipgloss.NewStyle().
			Foreground(lipgloss.Color("243")),
	}
}
