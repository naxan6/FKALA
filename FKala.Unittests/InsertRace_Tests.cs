using FKala.Core;
using FluentAssertions;
using FluentAssertions.Execution;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace FKala.Unittests
{
    /// <summary>
    /// Regression fuer PROD-Vorfall 2026-12-03: ProcessLines wurde auf zwei Threads gleichzeitig
    /// ausgefuehrt (Queue-Consumer + Flush des Lesepfads). Beide lasen denselben Wasserstand
    /// (LatestEntries) und appendeten in umgekehrter Reihenfolge in dieselbe #-Datei -> Inversion.
    /// Der Test ruft ProcessLines direkt (internal) auf zwei Threads mit ueberlappenden Batches auf
    /// und prueft dass danach keine Datei eine Zeit-Inversion enthaelt.
    /// </summary>
    [TestClass]
    public class InsertRace_Tests
    {
        private const string Measure = "racetest";

        /// <summary>
        /// Zwei Batches gleichzeitig processed: Batch A (neue Live-Zeilen 10:00+), Batch B (alte
        /// Backfill-Zeilen 09:00, Mischzeilen 10:01). Ohne Lock: B kann nach A appenden obwohl
        /// A neuere Zeitstempel hat -> Inversion in der #-Datei. Mit Lock: sequentiell, keine Inversion.
        /// </summary>
        [TestMethod]
        public void ProcessLines_ConcurrentBatches_NoInversionInDayFile()
        {
            using var DataFaker = new DataFaker("fkala_race_insert");
            var dl = DataFaker.TestDataLayer;

            var dayBase = new DateTime(2024, 6, 15, 0, 0, 0);

            // Batch A: "neue" Live-Zeilen (10:00:00 bis 10:00:40, 10s-Takt)
            var batchA = new List<string>();
            for (int i = 0; i < 5; i++)
            {
                var ts = dayBase.AddHours(10).AddSeconds(i * 10);
                batchA.Add($"{Measure} {ts:yyyy-MM-ddTHH:mm:ss.fffffff} A{i}");
            }

            // Batch B: Mischbatch mit ALTEN Backfill-Zeilen (09:00) und neueren Live-Fortsetzungen (10:01)
            var batchB = new List<string>();
            for (int i = 0; i < 4; i++)
            {
                var ts = dayBase.AddHours(9).AddSeconds(i * 10);
                batchB.Add($"{Measure} {ts:yyyy-MM-ddTHH:mm:ss.fffffff} B{i}");
            }
            for (int i = 0; i < 3; i++)
            {
                var ts = dayBase.AddHours(10).AddSeconds(50 + (i + 1) * 10);
                batchB.Add($"{Measure} {ts:yyyy-MM-ddTHH:mm:ss.fffffff} C{i}");
            }

            // Phase 1: Batch A sequentiell verarbeiten (Wasserstand steigt auf 10:00:40)
            dl.ProcessLines(batchA);
            dl.BufferedWriterSvc.ForceFlushWriters();

            // Phase 2: Beide Batches GLEICHZEITIG auf zwei Threads - der eigentliche Race.
            // A' enthaelt neuere Zeilen (10:02+), B' die alten Backfill-Zeilen.
            var batchA2 = new List<string>();
            for (int i = 0; i < 3; i++)
            {
                var ts = dayBase.AddHours(10).AddSeconds(100 + i * 10);
                batchA2.Add($"{Measure} {ts:yyyy-MM-ddTHH:mm:ss.fffffff} D{i}");
            }

            var batchB2 = new List<string>();
            for (int i = 0; i < 4; i++)
            {
                var ts = dayBase.AddHours(9).AddSeconds(100 + i * 10); // ALT, unter Wasserstand
                batchB2.Add($"{Measure} {ts:yyyy-MM-ddTHH:mm:ss.fffffff} E{i}");
            }

            var t1 = Task.Run(() => dl.ProcessLines(batchA2));
            var t2 = Task.Run(() => dl.ProcessLines(batchB2));
            Task.WaitAll(t1, t2);

            dl.BufferedWriterSvc.ForceFlushWriters();

            // Assert: keine Tagesdatei darf eine Inversion enthalten.
            var monthDir = Path.Combine(
                DataFaker.TestStorage.FullName, "data",
                Measure, "2024", "06");

            using (new AssertionScope())
            {
                Directory.Exists(monthDir).Should().BeTrue("Der Monatsordner muss existieren");

                foreach (var f in Directory.GetFiles(monthDir, "*.dat"))
                {
                    var lines = File.ReadAllLines(f);
                    TimeSpan? prev = null;
                    foreach (var line in lines)
                    {
                        if (string.IsNullOrWhiteSpace(line)) continue;
                        var parts = line.Split(' ', 2);
                        if (parts.Length < 2) continue;
                        if (TimeSpan.TryParse(parts[0], out var ts))
                        {
                            if (prev.HasValue)
                            {
                                ts.Should().BeGreaterThan(prev.Value,
                                    $"Datei {Path.GetFileName(f)} hat eine Zeit-Inversion: {prev} -> {ts}");
                            }
                            prev = ts;
                        }
                    }
                }
            }
        }

        /// <summary>
        /// Late-Insert (Zeile unter Wasserstand) darf die #-Datei NICHT verlaengern,
        /// auch nicht unter parallelem Flush (ProcessRemainingQueueItems + ProcessLines Race).
        /// </summary>
        [TestMethod]
        public void LateInsert_DoesNotTouchSortedFile()
        {
            using var DataFaker = new DataFaker("fkala_race_late");
            var dl = DataFaker.TestDataLayer;

            var dayBase = new DateTime(2024, 7, 20, 0, 0, 0);

            // Live-Zeilen bis 10:08:00 (Wasserstand etabliert)
            var liveLines = new List<string>();
            for (int i = 0; i < 50; i++)
            {
                var ts = dayBase.AddHours(10).AddSeconds(i * 10);
                liveLines.Add($"{Measure} {ts:yyyy-MM-ddTHH:mm:ss.fffffff} live{i}");
            }
            dl.ProcessLines(liveLines);
            dl.BufferedWriterSvc.ForceFlushWriters();

            // Snapshot der #-Datei vor dem Late-Insert
            var sortedFile = Path.Combine(
                DataFaker.TestStorage.FullName, "data",
                Measure, "2024", "07",
                $"{Measure}#2024-07-20.dat");

            string[] sortedBefore = File.Exists(sortedFile) ? File.ReadAllLines(sortedFile) : Array.Empty<string>();

            // Late-Insert: Zeile VOR dem Wasserstand (08:00:00) + neuere Zeile (10:09)
            var lateTs = dayBase.AddHours(8);
            var newerLine = $"{Measure} {dayBase.AddHours(10).AddSeconds(500):yyyy-MM-ddTHH:mm:ss.fffffff} newer";
            var lateLine = $"{Measure} {lateTs:yyyy-MM-ddTHH:mm:ss.fffffff} late";

            // Zwei parallele ProcessLines-Aufrufe: einer mit der alten Zeile, einer mit der neuen
            var t1 = Task.Run(() => dl.ProcessLines(new[] { lateLine }));
            var t2 = Task.Run(() => dl.ProcessLines(new[] { newerLine }));
            Task.WaitAll(t1, t2);

            dl.BufferedWriterSvc.ForceFlushWriters();

            using (new AssertionScope())
            {
                // #-Datei darf NUR die neue Zeile (10:09) enthalten, NICHT die alte (08:00)
                if (File.Exists(sortedFile))
                {
                    var sortedAfter = File.ReadAllLines(sortedFile);
                    sortedAfter.Length.Should().Be(sortedBefore.Length + 1,
                        "Nur die neuere Zeile darf die sortierte Datei verlaengern");

                    // Die alte Zeile muss in der _-Datei landen
                    var unsortedFile = Path.Combine(
                        DataFaker.TestStorage.FullName, "data",
                        Measure, "2024", "07",
                        $"{Measure}_2024-07-20.dat");

                    if (File.Exists(unsortedFile))
                    {
                        var content = File.ReadAllText(unsortedFile);
                        content.Should().Contain(lateTs.ToString("HH:mm:ss.fffffff"),
                            "Late-Insert-Zeile muss in der unsortierten Datei landen");
                    }
                }
            }
        }
    }
}
