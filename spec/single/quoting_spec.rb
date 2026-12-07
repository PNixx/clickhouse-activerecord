# frozen_string_literal: true

RSpec.describe ActiveRecord::ConnectionAdapters::Clickhouse::Quoting do
  let(:connection) { ActiveRecord::Base.connection }

  describe '#quote_string' do
    it 'escapes high binary bytes without changing the input' do
      value = "\x00\x7F\x80\xFF'\\xFF".b.freeze

      expect(connection.quote_string(value)).to eq("\x00\x7F\\x80\\xff''\\\\xFF")
    end

    it 'preserves ordinary UTF-8 text and escaping' do
      value = "Ação's \\path"

      expect(connection.quote_string(value)).to eq("Ação''s \\\\path")
    end

    it 'preserves ASCII-only binary strings' do
      expect(connection.quote_string('hello'.b)).to eq('hello')
    end

    it 'preserves empty binary strings' do
      expect(connection.quote_string(''.b)).to eq('')
    end
  end

  context 'when inserting binary and UTF-8 values', :migrations do
    let(:model) do
      Class.new(ActiveRecord::Base) do
        self.table_name = 'insertion_example'
      end
    end

    before do
      connection.create_table :insertion_example, id: false, options: 'Memory' do |t|
        t.column :binary_text, 'FixedString(1)', null: false
        t.string :utf8_text, null: false
      end
    end

    let(:attributes) { { binary_text: "\xFF".b, utf8_text: 'Ação' } }

    describe '#create!' do
      it 'preserves binary bytes and UTF-8 text' do
        model.create!(attributes)
        rows = model.pluck(Arel.sql('hex(binary_text)'), :utf8_text)

        expect(rows).to eq([['FF', 'Ação']])
      end
    end

    describe '#insert_all!' do
      it 'preserves binary bytes and UTF-8 text' do
        model.insert_all!([attributes])
        rows = model.pluck(Arel.sql('hex(binary_text)'), :utf8_text)

        expect(rows).to eq([['FF', 'Ação']])
      end
    end
  end
end
