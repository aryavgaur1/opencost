package provider

import (
	"encoding/json"
	"reflect"
	"sync"
	"testing"
)

func TestCustomProviderPricingSnapshots(t *testing.T) {
	readers := map[string]func(*CustomProvider) (interface{}, error){
		"summary": func(p *CustomProvider) (interface{}, error) {
			return p.PricingSourceSummary(), nil
		},
		"all nodes": (*CustomProvider).AllNodePricing,
	}
	for name, read := range readers {
		t.Run(name, func(t *testing.T) {
			for _, prices := range []map[string]*NodePrice{nil, {}} {
				p := &CustomProvider{Pricing: prices}
				got, err := read(p)
				if err != nil {
					t.Fatal(err)
				}
				if !reflect.DeepEqual(got, prices) {
					t.Fatalf("snapshot = %#v, want %#v", got, prices)
				}
			}

			original := NodePrice{CPU: "1", RAM: "2", GPU: "3"}
			p := &CustomProvider{Pricing: map[string]*NodePrice{
				"default": &original,
				"missing": nil,
			}}
			result, err := read(p)
			if err != nil {
				t.Fatal(err)
			}
			got := result.(map[string]*NodePrice)
			if !reflect.DeepEqual(got, p.Pricing) {
				t.Fatalf("snapshot = %#v, want %#v", got, p.Pricing)
			}

			p.Pricing["default"].CPU = "4"
			p.Pricing["new"] = &NodePrice{CPU: "5"}
			if *got["default"] != (NodePrice{CPU: "1", RAM: "2", GPU: "3"}) || got["new"] != nil {
				t.Fatal("provider update changed an existing snapshot")
			}

			got["default"].RAM = "6"
			delete(got, "missing")
			if p.Pricing["default"].RAM != "2" {
				t.Fatal("snapshot update changed provider pricing")
			}
			if _, ok := p.Pricing["missing"]; !ok {
				t.Fatal("snapshot deletion changed provider pricing")
			}
		})
	}
}

func TestCSVProviderPricingSourceSnapshot(t *testing.T) {
	for _, prices := range []map[string]*price{nil, {}} {
		p := &CSVProvider{Pricing: prices}
		if got := p.PricingSourceSummary(); !reflect.DeepEqual(got, prices) {
			t.Fatalf("snapshot = %#v, want %#v", got, prices)
		}
	}

	original := price{
		EndTimestamp: "2026-12-27T00:00:00Z", InstanceID: "node-1", Region: "region-1",
		AssetClass: "node", InstanceIDField: "spec.providerID", InstanceType: "type-1",
		MarketPriceHourly: "1", Version: "1",
	}
	want := original
	p := &CSVProvider{Pricing: map[string]*price{"node-1": &original, "missing": nil}}
	got := p.PricingSourceSummary().(map[string]*price)
	if !reflect.DeepEqual(got, p.Pricing) {
		t.Fatalf("snapshot = %#v, want %#v", got, p.Pricing)
	}
	p.Pricing["node-1"].MarketPriceHourly = "2"
	p.Pricing["node-2"] = &price{MarketPriceHourly: "3"}
	if *got["node-1"] != want || got["node-2"] != nil {
		t.Fatal("provider update changed an existing snapshot")
	}
	got["node-1"].MarketPriceHourly = "4"
	delete(got, "missing")
	if p.Pricing["node-1"].MarketPriceHourly != "2" {
		t.Fatal("snapshot update changed provider pricing")
	}
	if _, ok := p.Pricing["missing"]; !ok {
		t.Fatal("snapshot deletion changed provider pricing")
	}
}

func TestPricingSnapshotsConcurrentRefresh(t *testing.T) {
	custom := &CustomProvider{Pricing: map[string]*NodePrice{"default": {CPU: "1"}}}
	csv := &CSVProvider{Pricing: map[string]*price{"node-1": {MarketPriceHourly: "1"}}}
	cases := []struct {
		name    string
		read    func() interface{}
		refresh func()
	}{
		{
			name: "custom summary", read: custom.PricingSourceSummary,
			refresh: func() {
				custom.DownloadPricingDataLock.Lock()
				custom.Pricing["default"] = &NodePrice{CPU: "2"}
				custom.DownloadPricingDataLock.Unlock()
			},
		},
		{
			name: "custom all nodes",
			read: func() interface{} {
				data, _ := custom.AllNodePricing()
				return data
			},
			refresh: func() {
				custom.DownloadPricingDataLock.Lock()
				custom.Pricing["default"] = &NodePrice{CPU: "3"}
				custom.DownloadPricingDataLock.Unlock()
			},
		},
		{
			name: "CSV summary", read: csv.PricingSourceSummary,
			refresh: func() {
				csv.DownloadPricingDataLock.Lock()
				csv.Pricing = map[string]*price{"node-1": {MarketPriceHourly: "2"}}
				csv.DownloadPricingDataLock.Unlock()
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var wg sync.WaitGroup
			wg.Add(1)
			go func() {
				defer wg.Done()
				for range 100 {
					tc.refresh()
				}
			}()
			for range 100 {
				if _, err := json.Marshal(tc.read()); err != nil {
					t.Error(err)
				}
			}
			wg.Wait()
		})
	}
}
