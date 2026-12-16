package tui

import (
	"reflect"
	"testing"

	tea "github.com/charmbracelet/bubbletea"
)

type programOptionsNoopModel struct{}

func (programOptionsNoopModel) Init() tea.Cmd                         { return nil }
func (m programOptionsNoopModel) Update(tea.Msg) (tea.Model, tea.Cmd) { return m, nil }
func (programOptionsNoopModel) View() string                          { return "" }

// programStartupOptions reads Bubble Tea's startup option bits. The field is private, so a Bubble
// Tea upgrade that renames or retypes it fails this test loudly instead of passing vacuously.
func programStartupOptions(t *testing.T, p *tea.Program) int64 {
	t.Helper()
	field := reflect.ValueOf(p).Elem().FieldByName("startupOptions")
	if !field.IsValid() {
		t.Fatalf("bubbletea v1.3.10: *tea.Program has no startupOptions field; update the signal-handler guard test")
	}
	switch field.Kind() {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return field.Int()
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return int64(field.Uint())
	default:
		t.Fatalf("bubbletea v1.3.10: *tea.Program.startupOptions has kind %s; update the signal-handler guard test", field.Kind())
		return 0
	}
}

func TestTUIProgramOptionsOptOutOfBubbleTeaSignalHandler(t *testing.T) {
	want := programStartupOptions(t, tea.NewProgram(programOptionsNoopModel{}, tea.WithoutSignalHandler()))
	got := programStartupOptions(t, tea.NewProgram(programOptionsNoopModel{}, tuiProgramOptions()...))
	if want == 0 {
		t.Fatalf("bubbletea v1.3.10: WithoutSignalHandler sets no startup option bit; update the signal-handler guard test")
	}
	if got&want != want {
		t.Fatalf("tuiProgramOptions() lacks the Bubble Tea signal-handler opt-out: startup options %b, want bits %b", got, want)
	}
}
