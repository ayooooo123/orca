import ExpoModulesCore

public class OrcaHolepunchP2pModule: Module {
  public func definition() -> ModuleDefinition {
    Name("OrcaHolepunchP2p")
    Events("onP2pEvent")

    Function("isAvailable") { () -> Bool in
      return false
    }

    Function("warmup") {}
    Function("dial") { (_: Int, _: String) in }
    Function("sendText") { (_: Int, _: String) in }
    Function("sendBinaryBase64") { (_: Int, _: String) in }
    Function("close") { (_: Int, _: Int, _: String) in }
    Function("destroy") { (_: Int) in }
    Function("networkChanged") {}
    Function("suspend") {}
    Function("resume") {}
    Function("setRelayThrough") { (_: String?) in }
  }
}
