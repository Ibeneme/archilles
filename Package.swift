// swift-tools-version:5.9
import PackageDescription

let package = Package(
    name: "Archilles",
    platforms: [.iOS(.v15), .macOS(.v12)],
    products: [.library(name: "Archilles", targets: ["Archilles"])],
    targets: [
        .target(name: "Archilles", path: "clients/swift/Sources/Archilles"),
        .executableTarget(name: "conformance", dependencies: ["Archilles"], path: "clients/swift/Conformance"),
    ]
)
