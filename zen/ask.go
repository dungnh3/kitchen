package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"

	"charm.land/huh/v2"
)

// errCanceled reports that the user declined or aborted the questions.
var errCanceled = errors.New("canceled")

// asker asks the interactive questions one at a time, like a survey: each
// question is answered and echoed on one line before the next is shown. Go
// code decides which question comes next, so a question that depends on an
// earlier answer is asked only when it applies. Every method starts from
// the value it is given, which is the default the user can accept.
type asker interface {
	input(ctx context.Context, q question, v *string) error
	choose(ctx context.Context, q question, v *string) error
	chooseMany(ctx context.Context, q question, v *[]string) error
	confirm(ctx context.Context, q question, v *bool) error
	// note prints a line between two questions.
	note(msg string)
}

// question is one prompt. id is stable; tests answer by it.
type question struct {
	id          string
	title       string
	help        string
	placeholder string
	options     []option
	// validate checks an input or a choice; validateMany checks a
	// multiple choice.
	validate     func(string) error
	validateMany func([]string) error
}

type option struct{ label, value string }

// askerFor returns the asker for an interactive terminal on stdin, or nil
// when stdin is not a terminal.
func askerFor(stdin *os.File, out io.Writer) asker {
	if !isTerminal(stdin) {
		return nil
	}
	return huhAsker{out: out, echo: os.Getenv("TERM") != "dumb"}
}

func isTerminal(f *os.File) bool {
	if f == nil {
		return false
	}
	st, err := f.Stat()
	return err == nil && st.Mode()&os.ModeCharDevice != 0
}

// huhAsker runs each question as a one-field huh form on the terminal.
type huhAsker struct {
	out io.Writer
	// echo prints the answer after the question; huh clears the field when
	// it is done, except in accessible mode (TERM=dumb), which leaves it.
	echo bool
}

func (a huhAsker) run(ctx context.Context, f huh.Field) error {
	err := huh.NewForm(huh.NewGroup(f)).WithShowHelp(false).RunWithContext(ctx)
	if errors.Is(err, huh.ErrUserAborted) {
		return errCanceled
	}
	return err
}

func (a huhAsker) answered(q question, answer string) {
	if a.echo {
		_, _ = fmt.Fprintf(a.out, "✔ %s: %s\n", q.title, answer)
	}
}

func (a huhAsker) input(ctx context.Context, q question, v *string) error {
	f := huh.NewInput().Title(q.title).Description(q.help).Placeholder(q.placeholder).Value(v)
	f.Validate(trimmedValidator(q.validate))
	if err := a.run(ctx, f); err != nil {
		return err
	}
	*v = strings.TrimSpace(*v)
	a.answered(q, cmpOr(*v, "(empty)"))
	return nil
}

// trimmedValidator validates the answer without the spaces around it, the
// way input stores it, so a stray space is neither refused nor kept in a
// path, a module path or a name. A nil validate accepts every answer.
func trimmedValidator(validate func(string) error) func(string) error {
	return func(s string) error {
		if validate == nil {
			return nil
		}
		return validate(strings.TrimSpace(s))
	}
}

func (a huhAsker) choose(ctx context.Context, q question, v *string) error {
	f := huh.NewSelect[string]().Title(q.title).Description(q.help).Options(huhOptions(q.options)...).Value(v)
	if q.validate != nil {
		f.Validate(q.validate)
	}
	if err := a.run(ctx, f); err != nil {
		return err
	}
	a.answered(q, *v)
	return nil
}

func (a huhAsker) chooseMany(ctx context.Context, q question, v *[]string) error {
	f := huh.NewMultiSelect[string]().Title(q.title).Description(q.help).Options(huhOptions(q.options)...).Value(v)
	if q.validateMany != nil {
		f.Validate(q.validateMany)
	}
	if err := a.run(ctx, f); err != nil {
		return err
	}
	a.answered(q, cmpOr(strings.Join(*v, ", "), "(none)"))
	return nil
}

func (a huhAsker) confirm(ctx context.Context, q question, v *bool) error {
	f := huh.NewConfirm().Title(q.title).Description(q.help).Affirmative("Yes").Negative("No").Value(v)
	if err := a.run(ctx, f); err != nil {
		return err
	}
	a.answered(q, map[bool]string{true: "yes", false: "no"}[*v])
	return nil
}

func (a huhAsker) note(msg string) { _, _ = fmt.Fprintln(a.out, "  "+msg) }

func huhOptions(opts []option) []huh.Option[string] {
	out := make([]huh.Option[string], len(opts))
	for i, o := range opts {
		out[i] = huh.NewOption(o.label, o.value)
	}
	return out
}

func cmpOr(s, empty string) string {
	if s == "" {
		return empty
	}
	return s
}

// confirmCreate asks for a last yes before anything is written.
func confirmCreate(ctx context.Context, a asker, dir string) error {
	ok := true
	if err := a.confirm(ctx, question{id: "confirm", title: "Create the project in " + dir + "?"}, &ok); err != nil {
		return err
	}
	if !ok {
		return errCanceled
	}
	return nil
}
