using System;
using System.IO;

namespace FKala.Core.DataLayer.Infrastructure
{
    /// <summary>
    /// Positioniert einen StreamReader in einer zeitlich aufsteigend sortierten Zeilendatei (Roh-Tagesdatei,
    /// Cache-Jahresdatei) so, dass das Weiterlesen bei der Zielzeit einsetzt, ohne die Datei vorher zu lesen.
    ///
    /// Anlass: ohne diese Suche wird die Datei vollstaendig durchlaufen, auch wenn die Abfrage nur eine
    /// Stunde aus einer Tages- oder Jahresdatei benoetigt. Auf einer Spinnplatte ist das der Unterschied
    /// zwischen wenigen Positionierfahrten und dem kompletten Tages- bzw. Jahresdurchsatz pro Abfrage.
    ///
    /// Vorgehen: zeitanteilige Interpolationssuche (2-5 Spruenge) statt Binärsuche. Auf rotierenden Medien
    /// kostet jeder Sprung eine Suchfahrt (~8-10 ms), sequentielles Lesen ist dagegen billig (~150 MB/s).
    /// Eine Binärsuche wuerde ~25 Spruenge erzeugen; die Interpolation setzt bei gleichmaessigen Zeitreihen
    /// praktisch direkt ins Ziel. Der verbleibende Rest wird sequentiell (plattenfreundlich) abgearbeitet.
    ///
    /// Uebergabe an den Aufrufer: der Reader steht am Anfang einer Zeile, deren Zeit sicher VOR der
    /// Zielzeit liegt, und genau diese Zeile wird zurueckgegeben. Der Aufrufer verarbeitet sie wie eine
    /// normale erste Zeile; die vorhandene Zeitfenster-Filterung ueberspringt die paar Restzeilen. Das haelt
    /// zusammengehoerende Zeitaestrige (doppelte Zeitstempel in sortierten Dateien, aus spaeteren Inserts)
    /// automatisch zusammen, weil nie mitten in eine Serie gesprungen wird, sondern immer hinter einen
    /// beweisbar frueheren Zeitstempel.
    ///
    /// Sicherheit: der linke Anker wird ausschliesslich durch Zeilen mit Zeit &lt; Zielzeit erweitert, der
    /// rechte ausschliesslich durch Zeilen mit Zeit &gt;= Zielzeit. Laeuft die Suche in eine nicht
    /// interpretierbare Zeile (beschaedigter Inhalt), wird die Sequenzaufloesung ab dem linken Anker
    /// gemacht. Schlaegt der Seek insgesamt fehl, steht der Reader wieder auf Position 0 und der Aufrufer
    /// liest unveraendert von vorn.
    /// </summary>
    public static class TimeSeek
    {
        /// <summary>Liefert den Zeitstempel einer Zeile, oder null, wenn die Zeile keinen lesbaren Zeitstempel hat.</summary>
        public delegate DateTime? LineTimeProbe(string line);

        public enum Outcome
        {
            /// <summary>Kein Seek; Reader steht auf Position 0, Aufrufer liest wie bisher von vorn.</summary>
            NotApplied,
            /// <summary>Reader steht nach <see cref="SeekResult.ResumeLine"/>; Weiterlesen liefert die naechste Zeile.</summary>
            Positioned,
            /// <summary>Kein Datenpunkt &gt;= Zielzeit in dieser Datei; Reader steht am Dateiende.</summary>
            BeforeFirstLineOrEmpty,
            /// <summary>Alle Punkte der Datei liegen vor der Zielzeit; Reader steht am Dateiende, es ist nichts zu lesen.</summary>
            AllBeforeTarget,
        }

        public struct SeekResult
        {
            public Outcome Outcome;
            /// <summary>
            /// Bei <see cref="Outcome.Positioned"/> die bereits gelesene Zeile direkt vor dem Lesebereich
            /// (Zeit sicher &lt; Zielzeit). Der Aufrufer reicht sie als erste Zeile in seine Leseschleife.
            /// </summary>
            public string? ResumeLine;
        }

        /// <summary>Unter dieser Dateigroesse kostet ein Sprung mehr, als er sequentielles Lesen einspart.</summary>
        public const int MinFileLengthForSeek = 8 * 1024;

        /// <summary>Obergrenze interpolierter Spruenge; der Rest wird sequentiell gelesen.</summary>
        const int MaxInterpolationRounds = 10;

        /// <summary>Ab dieser Restdistanz wird nicht weiter gesprungen, sondern sequentiell gelesen.</summary>
        const long SequentialResolutionBytes = 32 * 1024;

        public static SeekResult SeekTo(StreamReader sr, DateTime target, LineTimeProbe probe, int minFileLengthForSeek = MinFileLengthForSeek)
        {
            var fs = sr.BaseStream;
            if (fs == null || !fs.CanSeek) return NotApplied();

            long fileLength = fs.Length;
            if (fileLength < minFileLengthForSeek) return NotApplied();

            // Linker Startpunkt: erste Zeile der Datei.
            var first = ReadLineAt(sr, 0, discardOverhang: false);
            if (first.EndOfFile) return new SeekResult() { Outcome = Outcome.BeforeFirstLineOrEmpty };

            DateTime? firstTime = probe(first.Line!);
            if (firstTime == null) return NotApplied();
            if (firstTime.Value >= target)
            {
                // Zielzeit liegt vor bzw. in der ersten Zeile: von vorn lesen, nichts zu gewinnen.
                return NotApplied();
            }

            // Rechter Anker: letzte inhaltliche Zeile, ueber ihren exakten Zeilenanfang.
            long lastLineStart = FindLastLineStart(fs, fileLength);
            if (lastLineStart < 0) return NotApplied();

            var last = ReadLineAt(sr, lastLineStart, discardOverhang: false);
            if (last.EndOfFile) return NotApplied();
            DateTime? lastTime = probe(last.Line!);
            if (lastTime == null) return NotApplied();
            if (lastTime.Value < target)
            {
                // Der spaeteste Punkt der Datei liegt vor der Zielzeit: hier ist nichts im Fenster.
                return new SeekResult() { Outcome = Outcome.AllBeforeTarget };
            }

            long posA = first.Position;        // Zeit < Zielzeit (gesichert)
            long ticksA = firstTime.Value.Ticks;
            long posB = lastLineStart;         // Zeit >= Zielzeit (gesichert)
            long ticksB = lastTime.Value.Ticks;
            string lineA = first.Line!;

            for (int round = 0; round < MaxInterpolationRounds; round++)
            {
                long gapBytes = posB - posA;
                if (gapBytes <= SequentialResolutionBytes) break;

                double ratio = 0.5;
                long spanTicks = ticksB - ticksA;
                if (spanTicks > 0)
                {
                    ratio = (double)(target.Ticks - ticksA) / spanTicks;
                    if (ratio < 0) ratio = 0;
                    else if (ratio > 1) ratio = 1;
                }
                // leicht gedaempfter Schritt: folgt der Zeitverteilung, verhindert Pendeln bei ungleichmaessigen Reihen
                long est = posA + (long)(gapBytes * ratio * 0.98);
                if (est <= posA) est = posA + 1;
                if (est >= posB) est = posB - 1;

                var cand = ReadLineAt(sr, est, discardOverhang: true);
                if (cand.EndOfFile)
                {
                    posB = est;                       // hinter dem Sprungpunkt liegen keine Zeilen mehr
                    continue;
                }
                DateTime? candTime = probe(cand.Line!);
                if (candTime == null) break;          // uninterpretierbare Zeile: sequentiell ab posA

                if (candTime.Value.Ticks < target.Ticks)
                {
                    posA = cand.Position;
                    ticksA = candTime.Value.Ticks;
                    lineA = cand.Line!;
                }
                else
                {
                    posB = cand.Position;
                    ticksB = candTime.Value.Ticks;
                }
            }

            // Reader am Anfang der letzten gesicherten Zeile mit Zeit < Zielzeit absetzen. Der Aufrufer liest
            // ab hier sequentiell weiter; die Reststrecke bis zur Zielzeit ist durch obige Grenze begrenzt.
            ReadLineAt(sr, posA, discardOverhang: false);
            return new SeekResult() { Outcome = Outcome.Positioned, ResumeLine = lineA };
        }

        private struct LineRead
        {
            public long Position;
            public string? Line;
            public bool EndOfFile;
        }

        /// <summary>
        /// Liest die erste Zeile, die bei <paramref name="bytePosition"/> vollstaendig beginnt. Bei
        /// <paramref name="discardOverhang"/> wird eine angeschnittene Zeile verworfen; das ist nur erlaubt,
        /// wenn das Ergebnis als "Zeit >= Zielzeit" ausgewertet wuerde, denn ein Zeilenrest kann nicht die
        /// erste Zielzeile sein, und es wird am naechsten vollen Zeilenanfang weitergesucht.
        /// </summary>
        private static LineRead ReadLineAt(StreamReader sr, long bytePosition, bool discardOverhang)
        {
            var fs = sr.BaseStream;
            fs.Position = bytePosition;
            sr.DiscardBufferedData();

            if (discardOverhang)
            {
                if (sr.ReadLine() == null)
                {
                    return new LineRead() { Position = bytePosition, EndOfFile = true };
                }
            }

            long lineStart = fs.Position;
            string? line = sr.ReadLine();
            if (line == null)
            {
                return new LineRead() { Position = lineStart, EndOfFile = true };
            }
            return new LineRead() { Position = lineStart, Line = line };
        }

        private static SeekResult NotApplied()
        {
            return new SeekResult() { Outcome = Outcome.NotApplied, ResumeLine = null };
        }

        /// <summary>
        /// Byteposition des Anfangs der letzten inhaltlichen Zeile, -1 wenn nicht ermittelbar.
        /// Der Datei-Schwanz wird als Byteblock gelesen: '\n' ist in UTF-8 nie Teil einer Mehrbyte-Folge,
        /// daher ist das auch bei Sonderzeichen in Wertetexten sicher.
        /// </summary>
        private static long FindLastLineStart(Stream fs, long fileLength)
        {
            const int Block = 4096;
            long start = Math.Max(0, fileLength - Block);
            int len = (int)(fileLength - start);
            byte[] buf = new byte[len];

            fs.Position = start;
            int total = 0;
            while (total < len)
            {
                int read = fs.Read(buf.AsSpan(total, len - total));
                if (read <= 0) break;
                total += read;
            }
            if (total == 0) return -1;

            int i = total - 1;
            // Die Datei endet meist mit einem Umbruch: die letzte inhaltliche Zeile liegt davor.
            while (i >= 0 && (buf[i] == (byte)'\n' || buf[i] == (byte)'\r')) i--;
            if (i < 0) return -1;
            while (i >= 0 && buf[i] != (byte)'\n') i--;

            if (i < 0)
            {
                // kein Umbruch im gelesenen Schwanz: die Zeile beginnt am Dateianfang
                return start == 0 ? 0 : -1;
            }
            long lineStart = start + i + 1;
            return lineStart >= fileLength ? -1 : lineStart;
        }
    }
}
