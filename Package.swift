// swift-tools-version:5.9
import PackageDescription

let package = Package(
    name: "Oxiwire",
    platforms: [.iOS(.v15), .macOS(.v12)],
    products: [.library(name: "Oxiwire", targets: ["Oxiwire"])],
    targets: [
        .target(name: "Oxiwire", path: "clients/swift/Sources/Oxiwire"),
        .executableTarget(name: "conformance", dependencies: ["Oxiwire"], path: "clients/swift/Conformance"),
    ]
)
