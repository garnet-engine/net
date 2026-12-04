require "./spec_helper"
require "../src/garnet-net/shared_state"

private alias SharedState = Garnet::Net::SharedState

private def codes(source : String) : Array(Tuple(String, Int32))
  SharedState.check_source(source, "game.cr").map { |finding| {finding.code, finding.line} }
end

describe Garnet::Net::SharedState do
  it "reports class variables written or mutated at run time" do
    codes(<<-CR).should eq([
      class Score
        @@total = 0
        @@seen = [] of Int32
        @@cache = {} of String => Int32

        def self.add(points)
          @@total += points
          @@best ||= points
          @@total = 0 if points < 0
          @@seen << points
          @@cache["last"] = points
          @@stats.count += 1
          @@seen.sort!
          @@seen.size
          @@cache["x"]?
        end
      end
      CR
      {"class_var_write", 7}, {"class_var_write", 8}, {"class_var_write", 9},
      {"class_var_mutation", 10}, {"class_var_mutation", 11}, {"class_var_mutation", 12}, {"class_var_mutation", 13},
    ])
  end

  it "reports constants and singletons written at run time, not at startup" do
    codes(<<-CR).should eq([
      REGISTRY = [] of String
      REGISTRY << "boot"
      LIMITS = {max: 3}

      class Game
        class_property score = 0
        class_getter instance = Game.new
        property lives = 3

        def tick(world)
          REGISTRY << "tick"
          Game.score = 2
          Game.instance.lives -= 1
          Game::TABLE["k"] = 1
          world.each { |entity| Game.score += entity.points }
          Game.new.lives = 4
          File.open("x").puts("y")
          REGISTRY.size
          LIMITS[:max]
          Game.instance
          @lives = 2
          lives = 5
        end
      end
      CR
      {"class_property", 6},
      {"constant_mutation", 11}, {"class_state_write", 12}, {"class_state_write", 13},
      {"constant_mutation", 14}, {"class_state_write", 15},
    ])
  end

  it "accepts lines marked garnet:shared-ok and skips macros" do
    codes(<<-CR).should be_empty
      class Renderer
        def self.init
          @@device = Device.new # garnet:shared-ok
          # garnet:shared-ok: one GPU per process
          @@queue << 1
        end

        macro register(name)
          @@names << {{name}}
        end
      end
      CR
  end

  it "checks directories, skipping lib/, and reports findings with locations as text and JSON" do
    dir = File.tempname("shared-state")
    Dir.mkdir_p(File.join(dir, "src", "lib"))
    Dir.mkdir_p(File.join(dir, "lib", "dep"))
    File.write(File.join(dir, "src", "game.cr"), "class Game\n  def self.reset\n    @@level = 1\n  end\nend\n")
    File.write(File.join(dir, "src", "lib", "skip.cr"), "def f\n  @@x = 1\nend\n")
    File.write(File.join(dir, "lib", "dep", "dep.cr"), "def g\n  @@y = 1\nend\n")
    File.write(File.join(dir, "notes.txt"), "@@z = 1")
    begin
      findings = SharedState.check([dir])
      findings.size.should eq(1)
      finding = findings.first
      finding.file.should eq(File.join(dir, "src", "game.cr"))
      finding.line.should eq(3)
      finding.column.should eq(5)
      finding.source.should eq("@@level = 1")
      finding.to_s.should eq("#{finding.file}:3:5: error [class_var_write] assigns class variable @@level, shared by every peer")
      json = JSON.parse(findings.to_json)
      json[0]["code"].should eq("class_var_write")
      json[0]["severity"].should eq("error")
      SharedState.files([File.join(dir, "src", "game.cr"), File.join(dir, "notes.txt")]).size.should eq(1)
    ensure
      FileUtils.rm_rf(dir)
    end
  end

  it "finds the arena example free of shared state" do
    SharedState.check([File.join(__DIR__, "..", "examples")]).should be_empty
  end

  it "raises on source that doesn't parse" do
    expect_raises(Crystal::SyntaxException) { SharedState.check_source("def (") }
  end
end
