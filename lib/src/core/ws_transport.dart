abstract class Transport {
  bool get isOpen;

  Stream<dynamic> get onMessage;
  Stream<void> get onDone;

  Future<void> connect(Uri url, {Map<String, String>? headers});
  Future<void> send(dynamic data);
  Future<void> close([int? code, String? reason]);
}
