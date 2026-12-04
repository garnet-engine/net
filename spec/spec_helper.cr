require "spec"
require "../src/garnet-net"

alias Net = Garnet::Net

# *value*, failing the example when it is `nil`.
def present!(value : T?) : T forall T
  value.nil? ? fail("Expected a value, got nil") : value
end
