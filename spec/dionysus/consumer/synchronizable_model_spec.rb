# frozen_string_literal: true

require "spec_helper"

RSpec.describe Dionysus::Consumer::SynchronizableModel do
  describe "#advances_dionysus_state?" do
    subject(:advances_dionysus_state) { synchronizable_model.advances_dionysus_state?(event_updated_at) }

    let(:configuration) { Dionysus::Consumer::Config.new }
    let(:stored_timestamp) { Time.utc(2026, 12, 4, 12, 0, 0, 123_456) }
    let(:model) { Struct.new(:synced_updated_at, :synced_created_at).new(stored_timestamp, nil) }
    let(:synchronizable_model) { described_class.new(configuration, model) }

    context "with an equal JSON timestamp" do
      let(:event_updated_at) { "2026-12-04T12:00:00.123456Z" }

      it { is_expected.to be(false) }
    end

    context "with an explicit offset representing the same instant" do
      let(:event_updated_at) { "2026-12-04T14:00:00.123456+02:00" }

      it { is_expected.to be(false) }
    end

    context "with a child version one microsecond newer" do
      let(:event_updated_at) { "2026-12-04T12:00:00.123457Z" }

      it { is_expected.to be(true) }
    end

    context "with a child version one microsecond older" do
      let(:event_updated_at) { "2026-12-04T12:00:00.123455Z" }

      it { is_expected.to be(false) }
    end

    context "with an equal typed timestamp" do
      let(:event_updated_at) { stored_timestamp }

      it { is_expected.to be(false) }
    end

    context "with a newer typed timestamp" do
      let(:event_updated_at) { stored_timestamp + 1 }

      it { is_expected.to be(true) }
    end

    context "without an incoming timestamp" do
      let(:event_updated_at) { nil }

      it { is_expected.to be(false) }
    end

    context "without a stored timestamp" do
      let(:stored_timestamp) { nil }
      let(:event_updated_at) { "2026-12-04T12:00:00.123456Z" }

      it { is_expected.to be(true) }
    end

    context "with an offsetless timestamp" do
      let(:event_updated_at) { "2026-12-04 12:00:00.123456" }

      around do |example|
        original_timezone = ENV.fetch("TZ", nil)
        ENV["TZ"] = "Pacific/Honolulu"
        Time.use_zone("Europe/Warsaw") { example.run }
      ensure
        ENV["TZ"] = original_timezone
      end

      it "treats the timestamp as UTC regardless of the process or Rails time zone" do
        expect(advances_dionysus_state).to be(false)
      end
    end

    context "with an offsetless timestamp one microsecond newer" do
      let(:event_updated_at) { "2026-12-04 12:00:00.123457" }

      around do |example|
        original_timezone = ENV.fetch("TZ", nil)
        ENV["TZ"] = "Pacific/Honolulu"
        Time.use_zone("Europe/Warsaw") { example.run }
      ensure
        ENV["TZ"] = original_timezone
      end

      it "treats the timestamp as UTC regardless of the process or Rails time zone" do
        expect(advances_dionysus_state).to be(true)
      end
    end
  end
end
