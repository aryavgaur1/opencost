package azure

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"reflect"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	cloudhttp "github.com/opencost/opencost/pkg/cloud/httputil"
	"github.com/opencost/opencost/pkg/cloud/models"
)

func azureSnapshotKey() *azureKey {
	return &azureKey{
		Labels: map[string]string{
			"topology.kubernetes.io/region":    "eastus",
			"node.kubernetes.io/instance-type": "Standard_NC6",
			"accelerator":                      "nvidia",
		},
		GPULabel: "accelerator", GPULabelValue: "nvidia",
	}
}

func azureSnapshotFixture() *Azure {
	return &Azure{
		Config: &azureMockConfig{customPricing: &models.CustomPricing{
			CPU: "0.04", Discount: "0%", NegotiatedDiscount: "0%", CurrencyCode: "USD",
			AzureBillingRegion: "US", AzureOfferDurableID: "MS-AZR-0003p",
			SpotLabel: defaultSpotLabel, SpotLabelValue: defaultSpotLabelValue,
		}},
		Pricing: map[string]*AzurePricing{
			azureSnapshotKey().Features(): {Node: &models.Node{
				Cost: "2", GPU: "cached", Reserved: &models.ReservedInstanceData{CPUCost: 1},
			}},
			"eastus,premium_smb": {PV: &models.PV{Cost: "0.2", Parameters: map[string]string{"tier": "premium"}}},
			"empty":              {},
			"nil":                nil,
			"nil parameters":     {PV: &models.PV{}},
			"empty parameters":   {PV: &models.PV{Parameters: map[string]string{}}},
		},
	}
}

func TestAzurePricingSnapshots(t *testing.T) {
	for _, method := range []string{"summary", "all node pricing"} {
		t.Run(method, func(t *testing.T) {
			read := func(p *Azure) map[string]*AzurePricing {
				if method == "summary" {
					return p.PricingSourceSummary().(map[string]*AzurePricing)
				}
				value, err := p.AllNodePricing()
				if err != nil {
					t.Fatal(err)
				}
				return value.(map[string]*AzurePricing)
			}
			for _, prices := range []map[string]*AzurePricing{nil, {}} {
				if got := read(&Azure{Pricing: prices}); !reflect.DeepEqual(got, prices) {
					t.Fatalf("snapshot = %#v, want %#v", got, prices)
				}
			}
			p := azureSnapshotFixture()
			got := read(p)
			if !reflect.DeepEqual(got, p.Pricing) {
				t.Fatal("snapshot changed pricing values")
			}
			key := azureSnapshotKey().Features()
			p.Pricing[key].Node.Cost = "3"
			p.Pricing[key].Node.Reserved.CPUCost = 2
			p.Pricing["eastus,premium_smb"].PV.Parameters["tier"] = "standard"
			p.Pricing["added"] = &AzurePricing{}
			if got[key].Node.Cost != "2" || got[key].Node.Reserved.CPUCost != 1 ||
				got["eastus,premium_smb"].PV.Parameters["tier"] != "premium" || got["added"] != nil {
				t.Fatal("provider update changed an existing snapshot")
			}
			got[key].Node.Cost = "4"
			got[key].Node.Reserved.CPUCost = 5
			got["eastus,premium_smb"].PV.Cost = "0.4"
			got["eastus,premium_smb"].PV.Parameters["tier"] = "other"
			delete(got, "nil")
			if p.Pricing[key].Node.Cost != "3" || p.Pricing[key].Node.Reserved.CPUCost != 2 ||
				p.Pricing["eastus,premium_smb"].PV.Cost != "0.2" ||
				p.Pricing["eastus,premium_smb"].PV.Parameters["tier"] != "standard" {
				t.Fatal("snapshot update changed cached pricing")
			}
			if _, ok := p.Pricing["nil"]; !ok {
				t.Fatal("snapshot deletion changed cached pricing")
			}
		})
	}
}

func TestAzureNodePricingOwnsCachedNode(t *testing.T) {
	p := azureSnapshotFixture()
	key := azureSnapshotKey()
	got, _, err := p.NodePricing(key)
	if err != nil {
		t.Fatal(err)
	}
	if got.GPU != "1" {
		t.Fatalf("GPU = %q, want 1", got.GPU)
	}
	if p.Pricing[key.Features()].Node.GPU != "cached" {
		t.Fatal("per-node GPU count changed cached pricing")
	}
	got.Cost = "4"
	got.Reserved.CPUCost = 5
	if p.Pricing[key.Features()].Node.Cost != "2" || p.Pricing[key.Features()].Node.Reserved.CPUCost != 1 {
		t.Fatal("caller update changed cached node pricing")
	}
}

func TestAzurePVPricingOwnsCachedPV(t *testing.T) {
	for name, key := range map[string]models.PVKey{
		"Azure Files": &azurePvKey{DefaultRegion: "eastus", DiskStorageClass: AzureFilePremiumStorageClass, IsAzureFiles: true},
		"generic":     azureSnapshotPVKey("eastus,premium_smb"),
	} {
		t.Run(name, func(t *testing.T) {
			p := azureSnapshotFixture()
			got, err := p.PVPricing(key)
			if err != nil {
				t.Fatal(err)
			}
			got.Cost = "4"
			got.Parameters["tier"] = "other"
			if p.Pricing["eastus,premium_smb"].PV.Cost != "0.2" ||
				p.Pricing["eastus,premium_smb"].PV.Parameters["tier"] != "premium" {
				t.Fatal("caller update changed cached volume pricing")
			}
		})
	}
}

type azureSnapshotPVKey string

func (key azureSnapshotPVKey) Features() string        { return string(key) }
func (key azureSnapshotPVKey) ID() string              { return "" }
func (key azureSnapshotPVKey) GetStorageClass() string { return AzureFilePremiumStorageClass }

type azurePricingTransport func(*http.Request) (*http.Response, error)

func (f azurePricingTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func azureRetailResponse() *http.Response {
	return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(
		`{"Items":[{"skuName":"NC6","productName":"Virtual Machines","retailPrice":1.5}]}`))}
}

func TestAzureRetailPricingKeepsConcurrentRefresh(t *testing.T) {
	p := azureSnapshotFixture()
	p.Pricing = nil
	client := cloudhttp.BoundedClient()
	original := client.Transport
	t.Cleanup(func() { client.Transport = original })
	client.Transport = azurePricingTransport(func(*http.Request) (*http.Response, error) {
		if !p.DownloadPricingDataLock.TryLock() {
			t.Error("retail request holds the pricing lock")
			return azureRetailResponse(), nil
		}
		p.replacePricing(map[string]*AzurePricing{azureSnapshotKey().Features(): {Node: &models.Node{Cost: "3"}}})
		p.DownloadPricingDataLock.Unlock()
		return azureRetailResponse(), nil
	})
	got, _, err := p.NodePricing(azureSnapshotKey())
	if err != nil {
		t.Fatal(err)
	}
	if got.Cost != "3" || p.Pricing[azureSnapshotKey().Features()].Node.Cost != "3" {
		t.Fatal("retail response replaced pricing refreshed during the request")
	}
	got.Cost = "4"
	if p.Pricing[azureSnapshotKey().Features()].Node.Cost != "3" {
		t.Fatal("retail result shares cached node data")
	}
}

func TestAzureRetailPricingDoesNotCacheAfterRefresh(t *testing.T) {
	for _, currency := range []string{"USD", "EUR"} {
		t.Run(currency, func(t *testing.T) {
			p := azureSnapshotFixture()
			p.Pricing = nil
			client := cloudhttp.BoundedClient()
			original := client.Transport
			t.Cleanup(func() { client.Transport = original })
			requests := 0
			client.Transport = azurePricingTransport(func(r *http.Request) (*http.Response, error) {
				requests++
				wantCurrency := currency
				if requests == 1 {
					wantCurrency = "USD"
				}
				if got := r.URL.Query().Get("currencyCode"); got != "'"+wantCurrency+"'" {
					t.Errorf("request currency = %q, want %q", got, wantCurrency)
				}
				if requests == 1 {
					if !p.DownloadPricingDataLock.TryLock() {
						t.Error("retail request holds the pricing lock")
						return azureRetailResponse(), nil
					}
					p.Config.(*azureMockConfig).customPricing.CurrencyCode = currency
					p.replacePricing(map[string]*AzurePricing{})
					p.DownloadPricingDataLock.Unlock()
					return azureRetailResponse(), nil
				}
				return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(
					`{"Items":[{"skuName":"NC6","productName":"Virtual Machines","retailPrice":3}]}`))}, nil
			})
			key := azureSnapshotKey()
			if _, _, err := p.NodePricing(key); err != nil {
				t.Fatal(err)
			}
			if _, ok := p.Pricing[key.Features()]; ok {
				t.Fatal("retail response populated a cache replaced during the request")
			}
			for i := 0; i < 2; i++ {
				node, _, err := p.NodePricing(key)
				if err != nil {
					t.Fatal(err)
				}
				if node.Cost != "3.000000" {
					t.Fatalf("cost = %q, want 3.000000 from the current catalog request", node.Cost)
				}
			}
			if requests != 2 {
				t.Fatalf("retail requests = %d, want 2", requests)
			}
		})
	}
}

func TestAzurePricingConcurrentReadersAndRefresh(t *testing.T) {
	p := azureSnapshotFixture()
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < 64; i++ {
			p.DownloadPricingDataLock.Lock()
			p.Pricing[azureSnapshotKey().Features()].Node.Cost = strconv.Itoa(i)
			p.Pricing[azureSnapshotKey().Features()].Node.Reserved.CPUCost = float64(i)
			p.Pricing["eastus,premium_smb"].PV.Parameters["tier"] = strconv.Itoa(i)
			p.DownloadPricingDataLock.Unlock()
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 64; i++ {
			all, err := p.AllNodePricing()
			if err != nil {
				t.Error(err)
			}
			node, _, err := p.NodePricing(azureSnapshotKey())
			if err != nil {
				t.Error(err)
			}
			for _, value := range []any{p.PricingSourceSummary(), all, node} {
				if _, err := json.Marshal(value); err != nil {
					t.Error(err)
				}
			}
		}
	}()
	wg.Wait()
}

func TestAzureRetailPricingConcurrentCacheMisses(t *testing.T) {
	const workers = 8
	p := azureSnapshotFixture()
	p.Pricing = nil
	client := cloudhttp.BoundedClient()
	original := client.Transport
	t.Cleanup(func() { client.Transport = original })
	var requests atomic.Int32
	ready := make(chan struct{})
	client.Transport = azurePricingTransport(func(*http.Request) (*http.Response, error) {
		if requests.Add(1) == workers {
			close(ready)
		}
		select {
		case <-ready:
		case <-time.After(10 * time.Second):
			err := errors.New("timed out waiting for concurrent retail requests")
			t.Error(err)
			return nil, err
		}
		return azureRetailResponse(), nil
	})
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			node, _, err := p.NodePricing(azureSnapshotKey())
			if err != nil {
				t.Error(err)
				return
			}
			node.Cost = "caller value"
		}()
	}
	close(start)
	wg.Wait()
	if got := requests.Load(); got != workers {
		t.Errorf("retail requests = %d, want %d", got, workers)
	}
	cached, ok := p.Pricing[azureSnapshotKey().Features()]
	if !ok || cached == nil || cached.Node == nil {
		t.Fatal("concurrent retail requests did not populate the cache")
	}
	if got := cached.Node.Cost; got != "1.500000" {
		t.Fatalf("cached cost = %q, want 1.500000", got)
	}
}

func TestAzureNodePricingConcurrentConfigRefresh(t *testing.T) {
	for _, cached := range []bool{true, false} {
		t.Run(strconv.FormatBool(cached), func(t *testing.T) {
			p := azureSnapshotFixture()
			if !cached {
				p.Pricing = nil
			}
			config := p.Config.(*azureMockConfig).customPricing
			client := cloudhttp.BoundedClient()
			original := client.Transport
			t.Cleanup(func() { client.Transport = original })
			client.Transport = azurePricingTransport(func(*http.Request) (*http.Response, error) {
				return nil, errors.New("retail pricing unavailable")
			})
			var wg sync.WaitGroup
			wg.Add(2)
			start := make(chan struct{})
			go func() {
				defer wg.Done()
				<-start
				for i := 0; i < 512; i++ {
					p.DownloadPricingDataLock.Lock()
					config.CurrencyCode = "EUR"
					config.CPU = strconv.Itoa(i)
					p.DownloadPricingDataLock.Unlock()
					runtime.Gosched()
				}
			}()
			go func() {
				defer wg.Done()
				<-start
				for i := 0; i < 128; i++ {
					if _, _, err := p.NodePricing(azureSnapshotKey()); err != nil {
						t.Error(err)
					}
				}
			}()
			close(start)
			wg.Wait()
		})
	}
}

type azureSnapshotConfigFailure struct {
	*azureMockConfig
	failOn int
	calls  int
	err    error
}

func (config *azureSnapshotConfigFailure) GetCustomPricingData() (*models.CustomPricing, error) {
	config.calls++
	if config.calls == config.failOn {
		return nil, config.err
	}
	return config.azureMockConfig.GetCustomPricingData()
}

func TestAzureNodePricingConfigErrorsReleaseLock(t *testing.T) {
	for _, failOn := range []int{1, 2} {
		t.Run(strconv.Itoa(failOn), func(t *testing.T) {
			p := azureSnapshotFixture()
			p.Pricing = nil
			configErr := errors.New("config unavailable")
			p.Config = &azureSnapshotConfigFailure{azureMockConfig: p.Config.(*azureMockConfig), failOn: failOn, err: configErr}
			client := cloudhttp.BoundedClient()
			original := client.Transport
			t.Cleanup(func() { client.Transport = original })
			client.Transport = azurePricingTransport(func(*http.Request) (*http.Response, error) {
				return nil, errors.New("retail pricing unavailable")
			})
			node, _, err := p.NodePricing(azureSnapshotKey())
			if err == nil || node != nil {
				t.Fatalf("node = %v, error = %v, want config failure", node, err)
			}
			if failOn == 1 && !errors.Is(err, configErr) {
				t.Fatalf("error = %v, want wrapped config error", err)
			}
			if !p.DownloadPricingDataLock.TryLock() {
				t.Fatal("config error left the pricing lock held")
			}
			p.DownloadPricingDataLock.Unlock()
		})
	}
}
