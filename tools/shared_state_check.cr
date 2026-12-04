require "option_parser"
require "../src/garnet-net/shared_state"

# Reports game code that keeps process-wide state, which in-process peers
# (`Garnet::Net::PeerSession`) would share. See `Garnet::Net::SharedState`.
#
#     crystal run tools/shared_state_check.cr -- src/ [--json] [--strict]
#
# Exits 1 when there are errors (or, with --strict, warnings), 2 on bad
# usage or source that doesn't parse.
json = false
strict = false
paths = [] of String
OptionParser.parse do |parser|
  parser.banner = "Usage: shared_state_check [--json] [--strict] PATH..."
  parser.on("--json", "Print findings as JSON") { json = true }
  parser.on("--strict", "Fail on warnings too") { strict = true }
  parser.on("-h", "--help", "Show this help") do
    puts parser
    exit
  end
  parser.unknown_args { |args| paths.concat(args) }
end
if paths.empty?
  STDERR.puts "shared_state_check: give at least one file or directory"
  exit 2
end

begin
  findings = Garnet::Net::SharedState.check(paths)
rescue ex : Crystal::SyntaxException
  STDERR.puts "shared_state_check: #{ex.message}"
  exit 2
end

if json
  puts findings.to_json
else
  findings.each { |finding| puts finding }
  errors = findings.count(&.severity.error?)
  puts "#{findings.size} finding#{findings.size == 1 ? "" : "s"} (#{errors} error#{errors == 1 ? "" : "s"})"
end
failed = findings.any? { |finding| finding.severity.error? || strict }
exit(failed ? 1 : 0)
