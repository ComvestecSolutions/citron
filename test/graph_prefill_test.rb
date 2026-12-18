require 'minitest/autorun'
require_relative '../lib/citron/graph'
require_relative '../lib/citron/qwen4_prompt_graph'

class GraphPrefillTest < Minitest::Test
  def test_temporary_address_map_finds_ranges_and_resolves_addresses
    base = Citron::Graph::TEMP_BASE
    addresses = Citron::Graph::TemporaryAddresses.new({
      base + 20 => 4,
      base => 3,
      base + 10 => 2
    }, base + 24)

    assert_equal base, addresses.owner(base)
    assert_equal base, addresses.owner(base + 2)
    assert_nil addresses.owner(base - 1)
    assert_nil addresses.owner(base + 3)
    assert_equal base + 10, addresses.owner(base + 10)
    assert_equal base + 10, addresses.owner(base + 11)
    assert_nil addresses.owner(base + 12)
    assert_equal base + 20, addresses.owner(base + 20)
    assert_equal base + 20, addresses.owner(base + 23)
    assert_nil addresses.owner(base + 24)

    addresses.locations = {base => 100, base + 10 => 200, base + 20 => 300}
    assert_equal 102, addresses.call(base + 2)
    assert_equal base + 3, addresses.call(base + 3)
    assert_equal 200, addresses.call(base + 10)
    assert_equal 303, addresses.call(base + 23)
  end

  def test_prompt_temporaries_reuse_memory_only_when_all_schedules_allow_it
    spans = {100 => [0,0], 200 => [1,1]}
    shared, stop = pack_temporaries(spans)
    assert_equal 0, shared.fetch(100)
    assert_equal 0, shared.fetch(200)
    assert_equal 4, stop

    alternate_overlap = {100 => [0,0], 200 => [0,0]}
    separate, stop = pack_temporaries(spans, [alternate_overlap])
    assert_equal [0,4], [separate.fetch(100), separate.fetch(200)].sort
    assert_equal 8, stop

    generic_overlap = {100 => [0,1], 200 => [1,2]}
    separate, stop = pack_temporaries(generic_overlap)
    assert_equal [0,4], [separate.fetch(100), separate.fetch(200)].sort
    assert_equal 8, stop
  end

  private

  def pack_temporaries(spans, others = [])
    graph = Citron::Qwen4PromptGraph.allocate
    graph.instance_variable_set(:@temporary, {100 => 4, 200 => 4})
    graph.instance_variable_set(:@shared_scratch, false)
    graph.send(:pack_temporaries, spans, 0, others)
  end
end
