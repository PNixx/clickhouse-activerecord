# frozen_string_literal: true

RSpec.describe 'Connection hardening' do
  let(:http_connection) { instance_double(Net::HTTP) }
  let(:success_body) { %(["result"]\n["UInt8"]\n[1]\n) }
  let(:success_response) { instance_double(Net::HTTPResponse, code: '200', body: success_body) }

  before do
    allow(http_connection).to receive(:keep_alive_timeout=)
    allow(http_connection).to receive(:read_timeout=)
    allow(http_connection).to receive(:write_timeout=)
    allow(http_connection).to receive(:ca_file=)
    allow(http_connection).to receive(:started?).and_return(true)
    allow(http_connection).to receive(:finish)
  end

  describe 'connect' do
    def net_http_start_args
      args = nil
      allow(Net::HTTP).to receive(:start) do |*a, **kw|
        args = { args: a, kwargs: kw }
        http_connection
      end
      ActiveRecord::Base.clickhouse_connection(config)
      args
    end

    context 'without open_timeout configured' do
      let(:config) { { adapter: 'clickhouse', host: 'localhost', database: 'db' } }

      it 'does not pass open_timeout to Net::HTTP.start, preserving its own default' do
        expect(net_http_start_args[:kwargs]).not_to have_key(:open_timeout)
      end
    end

    context 'with open_timeout configured' do
      let(:config) { { adapter: 'clickhouse', host: 'localhost', database: 'db', open_timeout: 5 } }

      it 'passes it through to Net::HTTP.start' do
        expect(net_http_start_args[:kwargs][:open_timeout]).to eq(5)
      end
    end

    context 'by default' do
      let(:config) { { adapter: 'clickhouse', host: 'localhost', database: 'db' } }

      it 'does not verify the TLS certificate, matching prior behavior' do
        expect(net_http_start_args[:kwargs][:verify_mode]).to eq(OpenSSL::SSL::VERIFY_NONE)
      end
    end

    context 'with insecure: false' do
      let(:config) { { adapter: 'clickhouse', host: 'localhost', database: 'db', insecure: false } }

      it 'verifies the TLS certificate' do
        expect(net_http_start_args[:kwargs][:verify_mode]).to eq(OpenSSL::SSL::VERIFY_PEER)
      end
    end

    context 'when DNS fails while opening the connection' do
      let(:config) { { adapter: 'clickhouse', host: 'localhost', database: 'db' } }
      let(:resolution_error) { Socket::ResolutionError.new('getaddrinfo(3): Try again') }

      before { allow_any_instance_of(ActiveRecord::ConnectionAdapters::ClickhouseAdapter).to receive(:sleep) }

      it 'retries a new connection and succeeds' do
        call_count = 0
        allow(Net::HTTP).to receive(:start) do
          call_count += 1
          call_count == 1 ? raise(resolution_error) : http_connection
        end

        ActiveRecord::Base.clickhouse_connection(config)

        expect(call_count).to eq(2)
      end

      it 'retries when Rails reconnects' do
        allow(Net::HTTP).to receive(:start).and_return(http_connection)
        adapter = ActiveRecord::Base.clickhouse_connection(config)

        call_count = 0
        allow(Net::HTTP).to receive(:start) do
          call_count += 1
          call_count == 1 ? raise(resolution_error) : http_connection
        end

        adapter.reconnect!

        expect(call_count).to eq(2)
      end

      it 'gives up after connection_retries' do
        allow(Net::HTTP).to receive(:start).and_raise(resolution_error)

        expect { ActiveRecord::Base.clickhouse_connection(config.merge(connection_retries: 2)) }
          .to raise_error(Socket::ResolutionError)
        expect(Net::HTTP).to have_received(:start).exactly(3).times
      end
    end

    context 'with sslca configured' do
      let(:config) { { adapter: 'clickhouse', host: 'localhost', database: 'db', sslca: '/path/to/ca.pem' } }

      it 'sets ca_file on the connection' do
        net_http_start_args
        expect(http_connection).to have_received(:ca_file=).with('/path/to/ca.pem')
      end
    end
  end

  describe 'the HTTP connection' do
    let(:config) { { adapter: 'clickhouse', host: 'localhost', database: 'db' } }

    subject(:adapter) { ActiveRecord::Base.clickhouse_connection(config) }

    before do
      allow(Net::HTTP).to receive(:start).and_return(http_connection)
      allow(http_connection).to receive(:post).and_return(success_response)
    end

    it 'is what Rails sees as the open connection' do
      expect(adapter).to be_connected
      expect(adapter).to be_active
    end

    it 'is used for every query, and survives Rails verifying it' do
      adapter.select_all('SELECT 1')
      adapter.verify!
      adapter.select_all('SELECT 1')

      expect(Net::HTTP).to have_received(:start).once
      expect(http_connection).to have_received(:post).twice
    end

    it 'runs every query of a transaction, where Rails cannot replace a connection' do
      adapter.transaction do
        adapter.execute('INSERT INTO t VALUES (1)')
        adapter.select_all('SELECT 1')
        adapter.execute('INSERT INTO t VALUES (2)')
      end

      expect(Net::HTTP).to have_received(:start).once
      expect(http_connection).to have_received(:post).exactly(3).times
    end

    it 'keeps working after a query fails inside a transaction' do
      error_response = instance_double(Net::HTTPResponse, code: '500', body: 'Code: 62. DB::Exception: Syntax error')
      insert_response = instance_double(Net::HTTPResponse, code: '200', body: '')
      allow(http_connection).to receive(:post).and_return(insert_response, error_response, success_response)

      adapter.transaction do
        adapter.execute('INSERT INTO t VALUES (1)')
        expect { adapter.select_all('SELECT nope') }.to raise_error(ActiveRecord::ActiveRecordError)
        expect(adapter.select_all('SELECT 1').rows).to eq([[1]])
      end
    end

    it 'is closed by disconnect! and opened again for the next query' do
      adapter.disconnect!

      expect(http_connection).to have_received(:finish)
      expect(adapter).not_to be_connected

      adapter.select_all('SELECT 1')

      expect(Net::HTTP).to have_received(:start).twice
    end

    it 'is closed when Rails replaces it' do
      adapter.reconnect!

      expect(http_connection).to have_received(:finish)
      expect(adapter).to be_connected
    end

    context 'when it was handed in through the connection setting' do
      let(:config) { { adapter: 'clickhouse', database: 'db', connection: http_connection } }

      it 'is left open, because it belongs to the caller' do
        adapter.reconnect!
        adapter.disconnect!

        expect(http_connection).not_to have_received(:finish)
      end
    end
  end

  describe 'session settings' do
    let(:config) do
      {
        adapter: 'clickhouse',
        host: 'localhost',
        database: 'db',
        max_execution_time: 25,
        cancel_http_readonly_queries_on_client_close: true
      }
    end

    subject(:adapter) { ActiveRecord::Base.clickhouse_connection(config) }

    before { allow(Net::HTTP).to receive(:start).and_return(http_connection) }

    it 'merges max_execution_time into the request params sent with every query' do
      expect(adapter.instance_variable_get(:@connection_config)[:max_execution_time]).to eq(25)
    end

    it 'merges cancel_http_readonly_queries_on_client_close into the request params' do
      expect(adapter.instance_variable_get(:@connection_config)[:cancel_http_readonly_queries_on_client_close]).to eq(true)
    end
  end

  describe '#exec_query' do
    let(:config) { { adapter: 'clickhouse', host: 'localhost', database: 'db' } }

    subject(:adapter) { ActiveRecord::Base.clickhouse_connection(config) }

    before { allow(Net::HTTP).to receive(:start).and_return(http_connection) }

    context 'on a fast connection-level failure' do
      it 'retries once on a fresh connection and succeeds' do
        call_count = 0
        allow(http_connection).to receive(:post) do
          call_count += 1
          call_count == 1 ? raise(Errno::ECONNRESET) : success_response
        end

        result = adapter.exec_query('SELECT 1')

        expect(call_count).to eq(2)
        expect(result.rows).to eq([[1]])
      end

      it 'only retries once, then raises ActiveRecord::ConnectionFailed' do
        allow(http_connection).to receive(:post).and_raise(EOFError)

        expect { adapter.exec_query('SELECT 1') }.to raise_error(ActiveRecord::ConnectionFailed)
        expect(http_connection).to have_received(:post).twice
      end
    end

    context 'when the connection cannot be opened' do
      let(:resolution_error) do
        Socket::ResolutionError.new('Failed to open TCP connection to clickhouse:8123 (getaddrinfo(3): Try again)')
      end

      before { allow(adapter).to receive(:sleep) }

      it 'retries a DNS failure and succeeds' do
        call_count = 0
        allow(http_connection).to receive(:post) do
          call_count += 1
          call_count == 1 ? raise(resolution_error) : success_response
        end

        result = adapter.select_all('SELECT 1')

        expect(call_count).to eq(2)
        expect(result.rows).to eq([[1]])
      end

      it 'retries writes too, since nothing was sent' do
        call_count = 0
        allow(http_connection).to receive(:post) do
          call_count += 1
          call_count == 1 ? raise(Errno::ECONNREFUSED) : instance_double(Net::HTTPResponse, code: '200', body: '')
        end

        adapter.execute('INSERT INTO t VALUES (1)')

        expect(call_count).to eq(2)
      end

      it 'gives up after connection_retries and raises the error' do
        allow(http_connection).to receive(:post).and_raise(resolution_error)

        expect { adapter.select_all('SELECT 1') }
          .to raise_error(ActiveRecord::StatementInvalid) { |e| expect(e.cause).to be_a(Socket::ResolutionError) }
        expect(http_connection).to have_received(:post).twice
      end

      context 'with connection_retries configured' do
        let(:config) { { adapter: 'clickhouse', host: 'localhost', database: 'db', connection_retries: 3 } }

        it 'retries that many times' do
          allow(http_connection).to receive(:post).and_raise(resolution_error)

          expect { adapter.select_all('SELECT 1') }.to raise_error(ActiveRecord::StatementInvalid)
          expect(http_connection).to have_received(:post).exactly(4).times
        end
      end
    end

    context 'when a proxy answers with a gateway error' do
      let(:bad_gateway) { instance_double(Net::HTTPResponse, code: '502', body: '<html>502 Bad Gateway</html>') }

      before { allow(adapter).to receive(:sleep) }

      def respond_with(*responses)
        allow(http_connection).to receive(:post).and_return(*responses)
      end

      it 'retries a read and succeeds' do
        respond_with(bad_gateway, success_response)

        expect(adapter.select_all('SELECT 1').rows).to eq([[1]])
        expect(http_connection).to have_received(:post).twice
      end

      it 'retries a read that starts with a comment' do
        respond_with(bad_gateway, success_response)

        adapter.select_all("/* app:buzzsprout */ SELECT 1")

        expect(http_connection).to have_received(:post).twice
      end

      it 'retries a 503' do
        respond_with(instance_double(Net::HTTPResponse, code: '503', body: 'Service Unavailable'), success_response)

        adapter.select_all('SELECT 1')

        expect(http_connection).to have_received(:post).twice
      end

      it 'does not retry a write' do
        respond_with(bad_gateway)

        expect { adapter.execute('INSERT INTO t VALUES (1)') }.to raise_error(ActiveRecord::ActiveRecordError, /502/)
        expect(http_connection).to have_received(:post).once
      end

      it 'does not retry a 504' do
        respond_with(instance_double(Net::HTTPResponse, code: '504', body: 'Gateway Timeout'))

        expect { adapter.select_all('SELECT 1') }.to raise_error(ActiveRecord::ActiveRecordError, /504/)
        expect(http_connection).to have_received(:post).once
      end

      it 'gives up after connection_retries' do
        respond_with(bad_gateway)

        expect { adapter.select_all('SELECT 1') }.to raise_error(ActiveRecord::ActiveRecordError, /502/)
        expect(http_connection).to have_received(:post).twice
      end
    end

    context 'on Net::ReadTimeout' do
      it 'does not retry and raises ActiveRecord::AdapterTimeout instead' do
        allow(http_connection).to receive(:post).and_raise(Net::ReadTimeout)

        expect { adapter.exec_query('SELECT 1') }.to raise_error(ActiveRecord::AdapterTimeout)
        expect(http_connection).to have_received(:post).once
      end
    end

    context 'when the server cancels the query via max_execution_time' do
      it 'raises ActiveRecord::StatementTimeout' do
        response = instance_double(
          Net::HTTPResponse,
          code: '500',
          body: 'Code: 159. DB::Exception: Timeout exceeded (TIMEOUT_EXCEEDED)'
        )
        allow(http_connection).to receive(:post).and_return(response)

        expect { adapter.exec_query('SELECT 1') }.to raise_error(ActiveRecord::StatementTimeout)
      end
    end
  end
end
