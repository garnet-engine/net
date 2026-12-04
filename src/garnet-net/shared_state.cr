require "json"
require "compiler/crystal/syntax"

module Garnet::Net
  # Finds game code that keeps state process-wide, where in-process peers
  # (`PeerSession`) would share it.
  #
  # Every peer is a World in one process, so anything kept outside a World
  # (class variables, constants holding containers, singletons) is one copy
  # shared by the server and every client. A client then sees the server's
  # writes, and the session stops being a faithful test.
  #
  # The check parses Crystal source (with the compiler's own parser) and
  # reports, with file and line:
  #
  # - `class_var_write`: assigning a class variable (`@@x = …`, `@@x += …`,
  #   `@@x ||= …`) inside a method. The declaration with its initial value,
  #   in a class body, is fine.
  # - `class_var_mutation`: calling a mutating method on a class variable,
  #   directly or through a chain of zero-argument calls (`@@cache[k] = v`,
  #   `@@list << x`, `@@stats.count += 1`, `@@seen.add(x)`).
  # - `constant_mutation`: the same on a constant (`REGISTRY << x`,
  #   `CACHE[k] = v`, `STATE.score = 3`). A constant is a path whose last
  #   part is in SCREAMING_CASE.
  # - `class_state_write`: calling a setter or a mutating method on a type,
  #   directly or through zero-argument calls (`Game.score = 1`,
  #   `Game.instance.score += 1`, `Registry.entries << x`), which is how
  #   `class_property` and singletons are written.
  # - `class_property` (a warning): declaring `class_property` or
  #   `class_setter`, which make a writable class variable.
  #
  # Mutating methods are setters (`x=`), `[]=`, `<<`, names ending in `!`,
  # and `push`, `pop`, `shift`, `unshift`, `insert`, `delete`, `delete_at`,
  # `delete_if`, `clear`, `concat`, `update`, `add`, `add?`, `put`, `fill`,
  # `replace`, `merge!`, `reject!`, `select!`, `map!`, `compact!`, `sort!`,
  # `uniq!`, `reverse!`, `shuffle!`, `rotate!`, `truncate`, `upsert`,
  # `set`, `store`, `increment`, `decrement`.
  #
  # Only code inside methods (`def`) and blocks counts: top-level and
  # class-body code runs once at startup, the same for every peer.
  #
  # It cannot see: state changed through a method that hides the write (a
  # class method `Registry.register(x)` that pushes onto `@@entries` is
  # reported where `@@entries` is written, not where it is called), state
  # kept in C libraries or `Thread`/`Fiber` locals, module instance
  # variables (`extend self` with `@x`), or `Pointer` writes. It may report
  # process-wide state that is meant to be shared, such as a renderer
  # handle; mark such a line with a `# garnet:shared-ok` comment (on the
  # line or the one above) to accept it.
  module SharedState
    enum Severity
      Warning
      Error
    end

    # One place that keeps process-wide state.
    record Finding, code : String, severity : Severity, file : String, line : Int32, column : Int32,
      message : String, source : String do
      def to_json(json : JSON::Builder) : Nil
        json.object do
          json.field "code", code
          json.field "severity", severity.to_s.downcase
          json.field "file", file
          json.field "line", line
          json.field "column", column
          json.field "message", message
          json.field "source", source
        end
      end

      def to_s(io : IO) : Nil
        io << file << ':' << line << ':' << column << ": " << severity.to_s.downcase
        io << " [" << code << "] " << message
      end
    end

    ALLOW = "garnet:shared-ok"

    MUTATING = %w[<< []= push pop shift unshift insert delete delete_at delete_if clear concat
      update add add? put fill replace truncate upsert set store increment decrement]

    # Checks every `.cr` file under *paths* (files or directories). Skips
    # `lib/` directories and hidden ones.
    def self.check(paths : Enumerable(String)) : Array(Finding)
      findings = [] of Finding
      files(paths).each { |file| findings.concat(check_source(File.read(file), file)) }
      findings
    end

    # Checks one file's source. Raises `Crystal::SyntaxException` if it
    # doesn't parse.
    def self.check_source(source : String, filename : String = "<source>") : Array(Finding)
      parser = Crystal::Parser.new(source)
      parser.filename = filename
      node = parser.parse
      lines = source.lines
      visitor = Visitor.new(filename, lines)
      node.accept(visitor)
      visitor.findings.reject do |finding|
        allowed?(lines, finding.line) || allowed?(lines, finding.line - 1)
      end
    end

    # The `.cr` files under *paths*, sorted.
    def self.files(paths : Enumerable(String)) : Array(String)
      found = [] of String
      paths.each do |path|
        if File.directory?(path)
          walk(path, found)
        elsif path.ends_with?(".cr")
          found << path
        end
      end
      found.sort!.uniq!
    end

    private def self.walk(dir : String, found : Array(String)) : Nil
      Dir.each_child(dir) do |name|
        next if name.starts_with?('.') || name == "lib"
        path = File.join(dir, name)
        if File.directory?(path)
          walk(path, found)
        elsif name.ends_with?(".cr")
          found << path
        end
      end
    end

    private def self.allowed?(lines : Array(String), line : Int32) : Bool
      line >= 1 && (lines[line - 1]?.try(&.includes?(ALLOW)) || false)
    end

    # :nodoc:
    class Visitor < Crystal::Visitor
      getter findings = [] of Finding
      @runtime = 0

      def initialize(@file : String, @lines : Array(String))
      end

      def visit(node : Crystal::Def) : Bool
        @runtime += 1
        node.body.accept(self)
        @runtime -= 1
        false
      end

      def visit(node : Crystal::Block) : Bool
        @runtime += 1
        node.body.accept(self)
        @runtime -= 1
        false
      end

      def visit(node : Crystal::Macro) : Bool
        false
      end

      def visit(node : Crystal::Assign) : Bool
        if @runtime > 0 && (target = node.target).is_a?(Crystal::ClassVar)
          report(node, "class_var_write", Severity::Error, "assigns class variable #{target.name}, shared by every peer")
        end
        true
      end

      def visit(node : Crystal::OpAssign) : Bool
        if @runtime > 0
          target = node.target
          if target.is_a?(Crystal::ClassVar)
            report(node, "class_var_write", Severity::Error, "assigns class variable #{target.name}, shared by every peer")
          elsif target.is_a?(Crystal::Call)
            setter = Crystal::Call.new(target.obj, "#{target.name}=")
            setter.location = node.location
            classify(setter, node)
          end
        end
        true
      end

      def visit(node : Crystal::Call) : Bool
        if node.obj.nil? && node.name.in?("class_property", "class_setter", "class_property?", "class_property!")
          report(node, "class_property", Severity::Warning, "#{node.name} declares a writable class variable, shared by every peer")
        elsif @runtime > 0
          classify(node, node)
        end
        true
      end

      def visit(node : Crystal::ASTNode) : Bool
        true
      end

      private def classify(call : Crystal::Call, at : Crystal::ASTNode) : Nil
        return unless mutating?(call.name)
        root = root_of(call.obj) || return
        case root
        when Crystal::ClassVar
          report(at, "class_var_mutation", Severity::Error, "mutates class variable #{root.name} with #{call.name}, shared by every peer")
        when Crystal::Path
          name = root.names.last
          if constant?(name)
            report(at, "constant_mutation", Severity::Error, "mutates constant #{root} with #{call.name}, shared by every peer")
          elsif !call.obj.is_a?(Crystal::Path) || setter?(call.name)
            report(at, "class_state_write", Severity::Error, "writes state of type #{root} with #{call.name}, shared by every peer")
          end
        end
      end

      # The class variable or path a chain of zero-argument calls (or
      # indexing) starts from.
      private def root_of(node : Crystal::ASTNode?) : Crystal::ASTNode?
        case node
        when Crystal::ClassVar, Crystal::Path
          node
        when Crystal::Call
          return if node.name.in?("new", "allocate", "dup", "clone")
          return unless node.args.empty? || node.name == "[]" || node.name == "[]?"
          return if node.block || node.block_arg
          root_of(node.obj)
        end
      end

      private def mutating?(name : String) : Bool
        setter?(name) || MUTATING.includes?(name) || (name.ends_with?('!') && name != "!")
      end

      private def setter?(name : String) : Bool
        name.ends_with?('=') && !name.in?("==", "!=", "<=", ">=", "===", "=~", "[]=") ||
          name == "[]="
      end

      private def constant?(name : String) : Bool
        name.matches?(/\A[A-Z][A-Z0-9_]*\z/) && name.size > 1
      end

      private def report(node : Crystal::ASTNode, code : String, severity : Severity, message : String) : Nil
        location = node.location
        line = location.try(&.line_number) || 0
        column = location.try(&.column_number) || 0
        source = (@lines[line - 1]? || "").strip
        @findings << Finding.new(code, severity, @file, line, column, message, source)
      end
    end
  end
end
