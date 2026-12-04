package main

import (
	"context"
	"reflect"
	"strings"
	"testing"
)

func TestIndependentTestPlanScenarios(t *testing.T) {
	page, err := consoleFiles.ReadFile("web/index.html")
	if err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		mode                       string
		steps                      []string
		startA, startB, endA, endB int
	}{
		{"E2E2", []string{"stop-broker", "send-t2", "send-t3", "restore-broker"}, 900, 100, 700, 300},
		{"I1", []string{"i1-charge", "i1-recover"}, 0, 0, 100, 0},
		{"I2", []string{"i2-send", "i2-recover"}, 100, 0, 0, 100},
		{"I3", []string{"i3-repeat"}, 10, 0, 9, 1},
		{"I4", []string{"i4-pause", "i4-transfer", "i4-resume"}, 100, 0, 70, 30},
	} {
		t.Run(tc.mode, func(t *testing.T) {
			if !strings.Contains(string(page), `<option value="`+tc.mode+`">`) {
				t.Fatal("scenario absent from selector")
			}
			cp := initialCheckpoint(tc.mode)
			if cp.a != tc.startA || cp.b != tc.startB {
				t.Errorf("wrong starting checkpoint %+v", cp)
			}
			var got []string
			for _, step := range stepsFor(tc.mode) {
				got = append(got, step.ID)
				cp = afterStep(step.ID, cp)
			}
			if !reflect.DeepEqual(got, tc.steps) || cp.a != tc.endA || cp.b != tc.endB {
				t.Errorf("preset steps %v, final checkpoint %+v", got, cp)
			}
			if _, err := newConsoleLab(context.Background(), settings{project: "wallet-test"}, tc.mode); err != nil {
				t.Fatal(err)
			}
		})
	}
}
