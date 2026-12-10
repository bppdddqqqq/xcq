class Xcq < Formula
  desc "Machine-wide reader-writer lock and queue for macOS test runs"
  homepage "https://github.com/bppdddqqqq/xcq"
  url "https://github.com/bppdddqqqq/xcq/archive/refs/tags/v1.0.0.tar.gz"
  # Placeholder checksum until the v1.0.0 tag exists.
  sha256 "0000000000000000000000000000000000000000000000000000000000000000"
  license "Apache-2.0"
  head "https://github.com/bppdddqqqq/xcq.git", branch: "main"

  depends_on macos: :monterey

  def install
    libexec.install "xcq", "xcqlib"
    bin.install_symlink libexec/"xcq"
  end

  service do
    name macos: "io.github.bppdddqqqq.xcq"
    run [opt_bin/"xcq", "daemon", "--foreground"]
    # Restart only after a failed exit. The daemon exits 0 when another
    # instance already holds daemon.lock and after SIGTERM; restarting on
    # either would spawn a duplicate or undo a stop.
    keep_alive successful_exit: false
    # Interactive, not Background: launchd throttles the CPU and I/O of a
    # Background job, and this one starts xcodebuild.
    process_type :interactive
    log_path var/"log/xcq.log"
    error_log_path var/"log/xcq.log"
    environment_variables PATH: std_service_path_env
  end

  test do
    assert_match(/\Axcq \d+\.\d+\.\d+\n\z/, shell_output("#{bin}/xcq --version"))
    ENV["XCQ_HOME"] = (testpath/"home").to_s
    assert_match "daemon: not running", shell_output("#{bin}/xcq status")
  end
end
