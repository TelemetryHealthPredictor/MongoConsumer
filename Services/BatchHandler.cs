using MongoLib;
using MongoLib.Documents;
using ParameterDataLib;

namespace MongoConsumer.Services
{
    /// <summary>
    /// Groups the frames of one topic into flights by the flight ID each frame carries.
    /// A new flight ID creates the flight; an ID that is already stored is skipped
    /// until the ID changes. One handler per topic, so live and import never mix.
    /// </summary>
    internal class BatchHandler
    {
        private const int MaxPendingPackets = 1024;

        private readonly ITelemetryWriter _writer;
        private readonly FlightSource _source;
        private readonly List<ParameterData[]> _pendingPackets = [];

        // The flight ID of the frames being handled now, and whether that flight is being skipped
        private long? _currentFlightId;
        private bool _skippingCurrentFlight;

        public BatchHandler(ITelemetryWriter writer, FlightSource source)
        {
            _writer = writer;
            _source = source;
        }

        public async Task ProcessAsync(TelemetryFrame frame, bool isNormal, CancellationToken ct = default)
        {
            if (frame.Batch is null || frame.Batch.Length == 0)
            {
                return;
            }

            if (frame.FlightId != _currentFlightId)
            {
                await StartFlightAsync(frame, isNormal, ct);
            }

            if (_skippingCurrentFlight)
            {
                return;
            }

            _pendingPackets.Add(frame.Batch);

            if (_pendingPackets.Count >= MaxPendingPackets)
            {
                await FlushAsync(ct);
            }
        }

        public async Task FlushAsync(CancellationToken ct = default)
        {
            if (_currentFlightId is not long flightId || _skippingCurrentFlight || _pendingPackets.Count == 0)
            {
                return;
            }

            await _writer.WritePacketsAsync(flightId, _pendingPackets, ct);
            _pendingPackets.Clear();
        }

        private async Task StartFlightAsync(TelemetryFrame frame, bool isNormal, CancellationToken ct)
        {
            // Finish the previous flight before switching
            await FlushAsync(ct);

            DateTime startTime = DateTimeOffset.FromUnixTimeMilliseconds((long)frame.Batch[0].TimestampMS).UtcDateTime;

            bool created = await _writer.TryCreateFlightAsync(frame.FlightId, _source, isNormal, startTime, ct);

            _currentFlightId = frame.FlightId;
            _skippingCurrentFlight = !created;

            Console.WriteLine(created
                ? $"{_source} flight {frame.FlightId}: created (isNormal = {isNormal})"
                : $"{_source} flight {frame.FlightId}: already stored, skipping its frames");
        }
    }
}
