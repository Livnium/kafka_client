import 'dart:io';

enum RelayLeg { downstream, upstream }

/// Both actions stop the stable read's dedicated TLS socket and may cause
/// ECONNRESET. EPIPE has only been observed during explicit client close.
enum RelayShutdown {
  close({32, 104}),
  cancel({104});

  final Set<int> expectedErrnos;
  const RelayShutdown(this.expectedErrnos);
}

/// Only the quiescent connection that flushed the second real 88 may be armed.
class TransactionRelayLifecycle {
  final int connectionId;
  final Set<int> _pending = {};
  int requests = 0, responses = 0;
  int? _requestsAtFlush;
  RelayShutdown? _shutdown;
  bool requestAfterCloseArm = false;
  int expectedCloseEvents = 0;

  TransactionRelayLifecycle(this.connectionId);
  int get pendingResponses => _pending.length;
  bool get second88Flushed => _requestsAtFlush != null;

  void requestReceived(int correlation) {
    if (_shutdown != null) requestAfterCloseArm = true;
    if (!_pending.add(correlation)) {
      throw StateError('Duplicate pending relay correlation');
    }
    requests++;
    if (_shutdown != null) {
      throw StateError('New request after intentional shutdown arm');
    }
  }

  void responseForwarded(int correlation) {
    if (!_pending.remove(correlation)) {
      throw StateError('Unmatched relay response');
    }
    responses++;
  }

  void markSecond88Flushed() {
    if (second88Flushed || pendingResponses != 0 || responses < 2) {
      throw StateError('Invalid second88 relay flush gate');
    }
    _requestsAtFlush = requests;
  }

  void armIntentionalShutdown(RelayShutdown action) {
    if (_requestsAtFlush != requests ||
        pendingResponses != 0 ||
        requestAfterCloseArm ||
        _shutdown != null) {
      throw StateError('Cannot arm non-quiescent or ungated shutdown');
    }
    _shutdown = action;
  }

  Map<String, Object?> observeError(
    Object error,
    RelayLeg leg, {
    required String callback,
  }) {
    final code = error is SocketException ? error.osError?.errorCode : null;
    final action = _shutdown;
    final expected = action != null &&
        leg == RelayLeg.downstream &&
        callback == 'downstream-stream-onError' &&
        error is SocketException &&
        action.expectedErrnos.contains(code) &&
        _requestsAtFlush == requests &&
        pendingResponses == 0 &&
        !requestAfterCloseArm &&
        expectedCloseEvents == 0;
    if (expected) expectedCloseEvents++;
    return {
      'event': expected
          ? 'expected-client-${action.name}-transport-event'
          : 'unexpected-relay-transport-event',
      'connectionId': connectionId,
      'leg': leg.name,
      'callback': callback,
      'errorType': error.runtimeType.toString(),
      'errno': code,
      'second88Flushed': second88Flushed,
      'intentionalClientClose': action == RelayShutdown.close,
      'intentionalCancellation': action == RelayShutdown.cancel,
      'pendingResponses': pendingResponses,
      'requestAfterCloseArm': requestAfterCloseArm,
      'requests': requests,
      'responses': responses,
      'expectedCloseEvents': expectedCloseEvents,
    };
  }
}
