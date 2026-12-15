import 'dart:io';
import 'package:test/test.dart';
import 'support/transaction_relay_lifecycle.dart';

final epipe = SocketException(
  'injected EPIPE',
  osError: OSError('broken pipe', 32),
);
final reset = SocketException(
  'injected ECONNRESET',
  osError: OSError('reset', 104),
);

TransactionRelayLifecycle gated() {
  final state = TransactionRelayLifecycle(7);
  state.requestReceived(41);
  state.responseForwarded(41);
  state.requestReceived(43);
  state.responseForwarded(43);
  state.markSecond88Flushed();
  return state;
}

void main() {
  test('cancellation allows one downstream reset only on the armed socket', () {
    final state = gated()..armIntentionalShutdown(RelayShutdown.cancel);
    Map<String, Object?> observe(TransactionRelayLifecycle connection) =>
        connection.observeError(reset, RelayLeg.downstream,
            callback: 'downstream-stream-onError');
    final event = observe(state);
    expect(event['event'], 'expected-client-cancel-transport-event');
    expect(event['errno'], 104);
    expect(event['intentionalClientClose'], isFalse);
    expect(event['intentionalCancellation'], isTrue);
    expect(event['expectedCloseEvents'], 1);
    expect(observe(state)['event'], 'unexpected-relay-transport-event');
    expect(observe(gated())['event'], 'unexpected-relay-transport-event');
  });
  test('cancellation rejects upstream, wrong callback, EPIPE and TLS errors',
      () {
    for (final (error, leg, callback) in [
      (reset, RelayLeg.upstream, 'downstream-stream-onError'),
      (reset, RelayLeg.downstream, 'upstream-stream-onError'),
      (epipe, RelayLeg.downstream, 'downstream-stream-onError'),
      (
        HandshakeException('TLS failure'),
        RelayLeg.downstream,
        'downstream-stream-onError'
      ),
    ]) {
      final state = gated()..armIntentionalShutdown(RelayShutdown.cancel);
      final event = state.observeError(error, leg, callback: callback);
      expect(event['event'], 'unexpected-relay-transport-event');
    }
  });
  test('cancellation requires a fresh flush gate with no later traffic', () {
    final state = TransactionRelayLifecycle(8);
    expect(() => state.armIntentionalShutdown(RelayShutdown.cancel),
        throwsStateError);
    expect(state.markSecond88Flushed, throwsStateError);
    final stale = gated()..requestReceived(45);
    expect(() => stale.armIntentionalShutdown(RelayShutdown.cancel),
        throwsStateError);
    stale.responseForwarded(45);
    expect(() => stale.armIntentionalShutdown(RelayShutdown.cancel),
        throwsStateError);
    expect(stale.markSecond88Flushed, throwsStateError);
    final armed = gated()..armIntentionalShutdown(RelayShutdown.cancel);
    expect(() => armed.armIntentionalShutdown(RelayShutdown.close),
        throwsStateError);
    expect(() => armed.requestReceived(47), throwsStateError);
    armed.responseForwarded(47);
    expect(
        armed.observeError(reset, RelayLeg.downstream,
            callback: 'downstream-stream-onError')['event'],
        'unexpected-relay-transport-event');
  });
  test(
    'only explicit quiescent downstream close EPIPE is retained as expected',
    () {
      final state = gated()..armIntentionalShutdown(RelayShutdown.close);
      final event = state.observeError(
        epipe,
        RelayLeg.downstream,
        callback: 'downstream-stream-onError',
      );
      expect(
        event,
        containsPair('event', 'expected-client-close-transport-event'),
      );
      expect(event, containsPair('requests', 2));
      expect(event, containsPair('responses', 2));
      expect(event, containsPair('errno', 32));
      expect(event, containsPair('connectionId', 7));
      expect(event, containsPair('leg', 'downstream'));
      expect(event, containsPair('pendingResponses', 0));
      expect(event, containsPair('second88Flushed', true));
      expect(event, containsPair('intentionalClientClose', true));
    },
  );
  test('close can reset a flushed socket once, even with SASL traffic', () {
    final state = TransactionRelayLifecycle(1);
    for (var id = 97; id <= 103; id++) {
      state.requestReceived(id);
      state.responseForwarded(id);
    }
    state.markSecond88Flushed();
    state.armIntentionalShutdown(RelayShutdown.close);
    final event = state.observeError(reset, RelayLeg.downstream,
        callback: 'downstream-stream-onError');
    expect(event['event'], 'expected-client-close-transport-event');
    expect(event['errno'], 104);
    expect(event['intentionalClientClose'], isTrue);
    expect(event['intentionalCancellation'], isFalse);
    expect(event['requests'], 7);
    expect(event['responses'], 7);
    expect(
        state.observeError(epipe, RelayLeg.downstream,
            callback: 'downstream-stream-onError')['event'],
        'unexpected-relay-transport-event');
  });
  test('same EPIPE on active connection is unexpected', () {
    final state = gated();
    expect(
      state.observeError(
        epipe,
        RelayLeg.downstream,
        callback: 'downstream-stream-onError',
      )['event'],
      'unexpected-relay-transport-event',
    );
  });
  test('upstream EPIPE remains unexpected after intentional close', () {
    final state = gated()..armIntentionalShutdown(RelayShutdown.close);
    expect(
      state.observeError(
        epipe,
        RelayLeg.upstream,
        callback: 'downstream-stream-onError',
      )['event'],
      'unexpected-relay-transport-event',
    );
  });
  test(
    'wrong errno and TLS authentication protocol errors remain failures',
    () {
      for (final error in <Object>[
        SocketException('timeout', osError: OSError('timeout', 110)),
        SocketException('unknown errno'),
        HandshakeException('TLS failure'),
        StateError('authentication rejection'),
        FormatException('malformed protocol'),
      ]) {
        final state = gated()..armIntentionalShutdown(RelayShutdown.close);
        expect(
          state.observeError(
            error,
            RelayLeg.downstream,
            callback: 'downstream-stream-onError',
          )['event'],
          'unexpected-relay-transport-event',
        );
      }
    },
  );
  test('no gate cannot arm and EPIPE stays unexpected', () {
    final state = TransactionRelayLifecycle(1);
    expect(() => state.armIntentionalShutdown(RelayShutdown.close),
        throwsStateError);
    expect(
      state.observeError(
        epipe,
        RelayLeg.downstream,
        callback: 'downstream-stream-onError',
      )['event'],
      'unexpected-relay-transport-event',
    );
  });
  test('pending response cannot gate or arm and EPIPE stays unexpected', () {
    final state = gated();
    state.requestReceived(45);
    expect(state.markSecond88Flushed, throwsStateError);
    expect(() => state.armIntentionalShutdown(RelayShutdown.close),
        throwsStateError);
    expect(
      state.observeError(
        epipe,
        RelayLeg.downstream,
        callback: 'downstream-stream-onError',
      )['event'],
      'unexpected-relay-transport-event',
    );
  });
  test(
    'new request after arm fails and permanently disqualifies later EPIPE',
    () {
      final state = gated()..armIntentionalShutdown(RelayShutdown.close);
      expect(() => state.requestReceived(45), throwsStateError);
      expect(
        state.observeError(
          epipe,
          RelayLeg.downstream,
          callback: 'downstream-stream-onError',
        )['event'],
        'unexpected-relay-transport-event',
      );
      state.responseForwarded(45);
      expect(
        state.observeError(
          epipe,
          RelayLeg.downstream,
          callback: 'downstream-stream-onError',
        )['event'],
        'unexpected-relay-transport-event',
      );
    },
  );
  test('duplicate expected shutdown errors are not broadly suppressed', () {
    final state = gated()..armIntentionalShutdown(RelayShutdown.close);
    expect(
      state.observeError(
        epipe,
        RelayLeg.downstream,
        callback: 'downstream-stream-onError',
      )['event'],
      'expected-client-close-transport-event',
    );
    expect(
      state.observeError(
        epipe,
        RelayLeg.downstream,
        callback: 'downstream-stream-onError',
      )['event'],
      'unexpected-relay-transport-event',
    );
  });
  test(
    'duplicate request or unmatched response remains instrumentation failure',
    () {
      final state = TransactionRelayLifecycle(1)..requestReceived(10);
      expect(() => state.requestReceived(10), throwsStateError);
      expect(() => state.responseForwarded(11), throwsStateError);
    },
  );
}
