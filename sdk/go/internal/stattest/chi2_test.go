package stattest

import (
	"encoding/json"
	"math"
	"os"
	"testing"
)

func TestChiSquareSFMatchesScipy(t *testing.T) {
	raw, err := os.ReadFile("../../../../testdata/chi2_sf_reference.json")
	if err != nil {
		t.Fatal(err)
	}
	var ref []struct {
		X  float64 `json:"x"`
		DF int     `json:"df"`
		SF float64 `json:"sf"`
	}
	if err := json.Unmarshal(raw, &ref); err != nil {
		t.Fatal(err)
	}
	for _, r := range ref {
		got := ChiSquareSF(r.X, r.DF)
		// Relative tolerance; 1 - P loses relative precision only for tiny
		// p-values, which the tests never compare against.
		if r.SF > 1e-12 && math.Abs(got-r.SF)/r.SF > 1e-7 {
			t.Errorf("ChiSquareSF(%g, %d) = %.12g, scipy %.12g", r.X, r.DF, got, r.SF)
		}
		if r.SF <= 1e-12 && got > 1e-10 {
			t.Errorf("ChiSquareSF(%g, %d) = %g, scipy %g", r.X, r.DF, got, r.SF)
		}
	}
}

func TestChiSquareIndependence2x2(t *testing.T) {
	// Hand-worked: row totals (60, 40), column totals (50, 50), n = 100, so
	// expected counts are 30, 30, 20, 20 and every |O - E| = 10:
	// stat = 2*(100/30) + 2*(100/20) = 16.666...
	tab := [2][2]int{{40, 20}, {10, 30}}
	stat, _ := ChiSquareIndependence2x2(tab)
	want := 0.0
	exp := [2][2]float64{{30, 30}, {20, 20}}
	for i := 0; i < 2; i++ {
		for j := 0; j < 2; j++ {
			d := float64(tab[i][j]) - exp[i][j]
			want += d * d / exp[i][j]
		}
	}
	if math.Abs(stat-want) > 1e-12 || math.Abs(stat-16.6666666666667) > 1e-9 {
		t.Fatalf("stat = %v, want %v", stat, want)
	}
}
