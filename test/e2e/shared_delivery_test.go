//go:build integration

package e2e

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/go-faster/couch/internal/coordinator"
	"github.com/go-faster/couch/internal/jobs"
)

func TestSharedImageDelivery(t *testing.T) {
	lab := newLab(t, 3)
	fixtures := lab.sharedImages(t)
	var baseline uint64
	t.Run("independent", func(t *testing.T) {
		baseline = independentPulls(t, lab, fixtures)
	})
	for _, mode := range []string{"cold", "warm", "prewarmed", "canceled", "late", "interrupted", "mixed", "unrelated"} {
		t.Run(mode, func(t *testing.T) {
			images := slices.Clone(fixtures)
			if mode == "unrelated" {
				images = []sharedFixture{fixtures[0], lab.unrelatedImage(t)}
			}
			s := newScenario(t, lab, "shared-"+mode)
			s.window = "2s"
			s.startContainerd(true)
			var interrupted string
			if mode == "interrupted" {
				interrupted = images[0].manifest.Layers[1].Digest.String()
				s.interruptLayer(interrupted)
				for i := range images {
					images[i].image = strings.Replace(images[i].image, lab.origin, s.origin, 1)
				}
			}
			if mode == "prewarmed" {
				_, err := s.ctr(t.Context(), lab.receivers[0].node, "images", "pull", "--local", "--plain-http",
					"--snapshotter", "native", "--platform", lab.platform, images[0].image)
				require.NoError(t, err)
			}
			if mode == "mixed" {
				s.blockMulticast()
			}
			s.startAgents()
			s.startDaemon("daemon", "4s", "24", "60s", false)
			if mode == "warm" {
				var initial []string
				for _, image := range images {
					initial = append(initial, s.submitFixture(image))
				}
				for _, url := range initial {
					require.Equal(t, jobs.Complete, s.awaitStatus(url).Phase)
				}
			}
			before := lab.registryReads(t)
			start := time.Now()
			urls := make([]string, len(images))
			for i, image := range images {
				urls[i] = s.submitFixture(image)
				if mode == "canceled" && i == 1 {
					mustNode(t, lab.sender, append([]string{couchBinary, "cancel", "-job", urls[i]}, tlsFlags("operator")...)...)
				}
				if mode == "late" && i == 0 {
					waitFor(t, 15*time.Second, "first shared cast", func(ctx context.Context) (bool, error) {
						status, err := s.status(ctx, urls[0])
						return status.Phase == jobs.Running, err
					})
				}
			}
			seen := make(map[string]map[string]coordinator.StatusReport)
			waves := make(map[string]jobs.SharedReport)
			var accounted uint64
			for i, image := range images {
				status := s.awaitStatus(urls[i])
				if mode == "canceled" && i == 1 {
					require.Equal(t, jobs.Canceled, status.Phase)
					continue
				}
				require.Equal(t, jobs.Complete, status.Phase, "%+v", status)
				require.Equal(t, image.image, status.ResolvedImage)
				require.Len(t, status.Transfers, len(image.manifest.Layers)+2)
				require.Len(t, status.Attempts, 1)
				require.NotNil(t, status.Shared)
				waves[status.Attempts[0].ID] = *status.Shared
				accounted += status.Attempts[0].OriginBytes
				for _, report := range status.Transfers {
					require.True(t, report.Encrypted)
					require.NotEmpty(t, report.Digest)
					require.NotNil(t, report.Work)
					require.Positive(t, report.Work.Subscribers)
					if seen[report.Digest] == nil {
						seen[report.Digest] = make(map[string]coordinator.StatusReport)
					}
					seen[report.Digest][report.TransferID] = report
					for _, agent := range report.Agents {
						require.Equal(t, coordinator.Complete, agent.Result)
						cached := mode == "warm" || mode == "prewarmed" && agent.ID == lab.receivers[0].id
						if mode == "late" && i == 1 && (report.Digest == images[0].manifest.Layers[0].Digest.String() ||
							report.Digest == images[0].manifest.Layers[1].Digest.String()) {
							cached = true
						}
						require.Equal(t, cached, agent.Cached, "%s on %s", report.Digest, agent.ID)
					}
				}
				for _, receiver := range image.targets {
					out, err := s.ctr(t.Context(), receiver.node, "run", "--rm", "--snapshotter", "native", image.image, "couch-"+image.name)
					require.NoError(t, err)
					require.Equal(t, "couch-"+image.name, out)
					t.Logf("%s on %s runnable after %s", image.name, receiver.id, time.Since(start))
				}
			}
			after := lab.registryReads(t)
			layerDigests := make(map[string]bool)
			for i, image := range images {
				if mode == "canceled" && i == 1 {
					continue
				}
				for _, desc := range image.manifest.Layers {
					layerDigests[desc.Digest.String()] = true
				}
			}
			var casts, repairs, originBytes uint64
			var totalCasts, totalRepair, totalData, totalParity uint64
			var gets int
			for _, digest := range slices.Sorted(maps.Keys(seen)) {
				read := after[digest]
				read.Gets -= before[digest].Gets
				read.Bytes -= before[digest].Bytes
				if digest == interrupted {
					injected := mustNode(t, lab.sender, "curl", "--fail", "--silent", "http://"+s.origin+"/interrupted")
					bytes, err := strconv.ParseUint(injected, 10, 64)
					require.NoError(t, err)
					require.EqualValues(t, interruptedBytes, bytes)
					read.Gets++
					read.Bytes += bytes
				}
				wantGets := 1
				if mode == "warm" {
					wantGets = 0
				}
				if digest == interrupted {
					wantGets++
				}
				require.Equal(t, wantGets, read.Gets, "registry GETs for %s", digest)
				originBytes += read.Bytes
				gets += read.Gets
				var logical, repair uint64
				var blobGets int
				var blobBytes uint64
				for _, report := range seen[digest] {
					blobGets += report.Work.RegistryGETs
					blobBytes += report.Work.OriginBytes
					totalData += report.DataBytes
					totalParity += report.ParityBytes
					if report.MulticastBytes > 0 {
						logical++
					}
					repair += report.FallbackBytes
				}
				require.Equal(t, read.Gets, blobGets, "GETs for %s", digest)
				require.Equal(t, read.Bytes, blobBytes, "origin bytes for %s", digest)
				totalCasts += logical
				totalRepair += repair
				kind := "metadata"
				if layerDigests[digest] {
					kind = "layer"
					casts += logical
					repairs += repair
				}
				t.Logf("%s %s GETs=%d bytes=%d casts=%d repair=%d", kind, digest, read.Gets, read.Bytes, logical, repair)
			}
			wantLayers := 5
			if mode == "canceled" || mode == "unrelated" {
				wantLayers = 4
			}
			require.Len(t, layerDigests, wantLayers)
			wantImages := len(images)
			if mode == "canceled" {
				wantImages--
			}
			require.Len(t, seen, wantLayers+2*wantImages)
			wantCasts := uint64(wantLayers)
			if mode == "warm" {
				wantCasts = 0
			}
			if mode == "late" {
				wantCasts += 2
			}
			if mode == "mixed" {
				wantCasts--
				var wantRepair uint64
				for _, layer := range images[2].manifest.Layers {
					wantRepair += uint64(layer.Size)
				}
				require.Equal(t, wantRepair, repairs)
			} else {
				require.Zero(t, repairs)
			}
			require.Equal(t, wantCasts, casts)
			require.Equal(t, originBytes, accounted)
			var sum jobs.SharedReport
			for _, wave := range waves {
				require.Equal(t, wave.RequestedBytes-wave.UniqueBytes, wave.CoalescedBytes)
				require.Positive(t, wave.QueueAge)
				require.LessOrEqual(t, wave.PeakSlots, wave.SlotCapacity)
				sum.RegistryGETs += wave.RegistryGETs
				sum.OriginBytes += wave.OriginBytes
				sum.RetryGETs += wave.RetryGETs
				sum.RetryBytes += wave.RetryBytes
				sum.Casts += wave.Casts
				sum.DataBytes += wave.DataBytes
				sum.ParityBytes += wave.ParityBytes
				sum.FallbackBytes += wave.FallbackBytes
				sum.CoalescedBytes += wave.CoalescedBytes
				sum.RequestedBytes += wave.RequestedBytes
				sum.UniqueBytes += wave.UniqueBytes
				sum.StagedBytes += wave.StagedBytes
			}
			require.Equal(t, gets, sum.RegistryGETs)
			require.Equal(t, originBytes, sum.OriginBytes)
			require.EqualValues(t, totalCasts, sum.Casts)
			require.Equal(t, totalData, sum.DataBytes)
			require.Equal(t, totalParity, sum.ParityBytes)
			require.Equal(t, totalRepair, sum.FallbackBytes)
			if mode == "interrupted" {
				require.Equal(t, 1, sum.RetryGETs)
				require.EqualValues(t, images[0].manifest.Layers[1].Size, sum.RetryBytes)
			} else {
				require.Zero(t, sum.RetryGETs)
			}
			if mode == "cold" {
				require.Equal(t, baseline, sum.RequestedBytes)
				require.Equal(t, originBytes, sum.UniqueBytes)
				require.Equal(t, baseline-originBytes, sum.CoalescedBytes)
				t.Logf("independent bytes=%d shared bytes=%d saved by coalescing=%d", baseline, originBytes, sum.CoalescedBytes)
			}
			if mode == "warm" {
				require.Zero(t, sum.StagedBytes)
				require.Zero(t, sum.OriginBytes)
			}
			if mode == "unrelated" {
				require.Zero(t, sum.CoalescedBytes)
			}
			t.Logf("%s distinct layers=%d casts=%d origin bytes=%d repair bytes=%d", mode, wantLayers, casts, originBytes, repairs)
			if mode == "canceled" {
				require.Equal(t, before[images[1].manifest.Layers[2].Digest.String()], after[images[1].manifest.Layers[2].Digest.String()])
			}
			for _, receiver := range lab.receivers {
				list, err := s.ctr(t.Context(), receiver.node, "images", "ls", "-q")
				require.NoError(t, err)
				for i, image := range images {
					want := slices.Contains(image.targets, receiver) && (mode != "canceled" || i != 1)
					require.Equal(t, want, strings.Contains(list, image.image), fmt.Sprintf("%s on %s", image.name, receiver.id))
				}
			}
		})
	}
}
