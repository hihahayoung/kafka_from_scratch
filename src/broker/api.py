"""Flask API endpoints for the broker."""

import os
import json
import time
import queue
from flask import Flask, jsonify, request, render_template, Response, redirect, url_for
from flask_restx import Api, Resource, fields, Namespace
from flask_cors import CORS
from src.broker.broker import Broker
from src.utils.exceptions import (
    TopicNotFoundException,
    PartitionNotFoundException,
    NotLeaderException,
    NotEnoughReplicasException
)

# Get the project root directory
PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

# Create Flask app with frontend paths
app = Flask(
    __name__,
    static_folder=os.path.join(PROJECT_ROOT, 'frontend', 'static'),
    template_folder=os.path.join(PROJECT_ROOT, 'frontend', 'templates')
)
CORS(app)

# Initialize Flask-RESTX
api = Api(
    app,
    version='1.0',
    title='Kafka-like Message Broker API',
    description='A simple Kafka-like distributed message broker',
    doc='/swagger'
)

# Create namespaces
topics_ns = api.namespace('api/v1/topics', description='Topic operations')
brokers_ns = api.namespace('api/v1/brokers', description='Broker operations')
consumer_groups_ns = api.namespace('api/v1/consumer-groups', description='Consumer group operations')
internal_ns = api.namespace('internal', description='Internal replication APIs')

# Define models for Swagger
message_model = api.model('Message', {
    'key': fields.String(description='Message key', required=False),
    'value': fields.String(description='Message value', required=True),
    'partition': fields.Integer(description='Target partition', required=False),
    'headers': fields.Raw(description='Message headers', required=False)
})

topic_model = api.model('Topic', {
    'name': fields.String(description='Topic name', required=True),
    'num_partitions': fields.Integer(description='Number of partitions', default=1),
    'replication_factor': fields.Integer(description='Replication factor', default=3)
})

offset_commit_model = api.model('OffsetCommit', {
    'offsets': fields.Raw(description='Offsets to commit: {topic: {partition: offset}}', required=True)
})

# Global broker instance (will be set in create_app)
broker = None

def create_app(broker_instance: Broker):
    """Create Flask app with broker instance.

    Args:
        broker_instance: Broker instance

    Returns:
        Flask app
    """
    global broker
    broker = broker_instance
    return app

# Topic endpoints
@topics_ns.route('')
class TopicList(Resource):
    @topics_ns.doc('list_topics')
    def get(self):
        """List all topics."""
        try:
            topics = broker.get_topics()
            return jsonify(topics)
        except Exception as e:
            return {'error': str(e)}, 500

    @topics_ns.doc('create_topic')
    @topics_ns.expect(topic_model)
    def post(self):
        """Create a new topic."""
        try:
            data = request.get_json()
            metadata = broker.create_topic(
                name=data['name'],
                num_partitions=data.get('num_partitions', 1),
                replication_factor=data.get('replication_factor', 3)
            )
            return jsonify(metadata)
        except Exception as e:
            return {'error': str(e)}, 500

@topics_ns.route('/<string:topic>')
@topics_ns.param('topic', 'Topic name')
class TopicDetail(Resource):
    @topics_ns.doc('get_topic')
    def get(self, topic):
        """Get topic metadata."""
        try:
            metadata = broker.get_topic_metadata(topic)
            return jsonify(metadata)
        except TopicNotFoundException as e:
            return {'error': str(e)}, 404
        except Exception as e:
            return {'error': str(e)}, 500

    @topics_ns.doc('delete_topic')
    def delete(self, topic):
        """Delete a topic."""
        try:
            broker.delete_topic(topic)
            return {'message': f'Topic {topic} deleted'}
        except Exception as e:
            return {'error': str(e)}, 500

@topics_ns.route('/<string:topic>/messages')
@topics_ns.param('topic', 'Topic name')
class TopicMessages(Resource):
    @topics_ns.doc('produce_message')
    @topics_ns.expect(message_model)
    def post(self, topic):
        """Produce a message to a topic."""
        try:
            data = request.get_json()
            result = broker.produce_message(
                topic_name=topic,
                value=data['value'],
                key=data.get('key'),
                partition_id=data.get('partition'),
                headers=data.get('headers')
            )
            return jsonify(result)
        except TopicNotFoundException as e:
            return {'error': str(e)}, 404
        except NotLeaderException as e:
            return {'error': str(e)}, 503
        except NotEnoughReplicasException as e:
            return {'error': str(e)}, 503
        except Exception as e:
            return {'error': str(e)}, 500

    @topics_ns.doc('consume_messages')
    @topics_ns.param('offset', 'Starting offset', type='integer', default=0)
    @topics_ns.param('limit', 'Maximum messages to fetch', type='integer', default=10)
    def get(self, topic):
        """Consume messages from a topic."""
        try:
            offset = int(request.args.get('offset', 0))
            limit = int(request.args.get('limit', 10))

            result = broker.consume_messages(
                topic_name=topic,
                offset=offset,
                max_messages=limit
            )
            return jsonify(result)
        except TopicNotFoundException as e:
            return {'error': str(e)}, 404
        except NotLeaderException as e:
            return {'error': str(e)}, 503
        except Exception as e:
            return {'error': str(e)}, 500

@topics_ns.route('/<string:topic>/partitions/<int:partition>/messages')
@topics_ns.param('topic', 'Topic name')
@topics_ns.param('partition', 'Partition number')
class PartitionMessages(Resource):
    @topics_ns.doc('consume_partition_messages')
    @topics_ns.param('offset', 'Starting offset', type='integer', default=0)
    @topics_ns.param('limit', 'Maximum messages to fetch', type='integer', default=10)
    def get(self, topic, partition):
        """Consume messages from a specific partition."""
        try:
            offset = int(request.args.get('offset', 0))
            limit = int(request.args.get('limit', 10))

            result = broker.consume_messages(
                topic_name=topic,
                partition_id=partition,
                offset=offset,
                max_messages=limit
            )
            return jsonify(result)
        except TopicNotFoundException as e:
            return {'error': str(e)}, 404
        except PartitionNotFoundException as e:
            return {'error': str(e)}, 404
        except NotLeaderException as e:
            return {'error': str(e)}, 503
        except Exception as e:
            return {'error': str(e)}, 500

# Broker endpoints
@brokers_ns.route('')
class BrokerList(Resource):
    @brokers_ns.doc('list_brokers')
    def get(self):
        """List all brokers (returns this broker's info)."""
        try:
            info = broker.get_broker_info()
            return jsonify([info])
        except Exception as e:
            return {'error': str(e)}, 500

@brokers_ns.route('/<int:broker_id>/health')
@brokers_ns.param('broker_id', 'Broker ID')
class BrokerHealth(Resource):
    @brokers_ns.doc('broker_health')
    def get(self, broker_id):
        """Check broker health."""
        if broker_id == broker.broker_id:
            return {'status': 'healthy', 'broker_id': broker_id}
        return {'error': 'Broker not found'}, 404

# Consumer Group Offset endpoints
@consumer_groups_ns.route('/<string:group_id>/offsets')
@consumer_groups_ns.param('group_id', 'Consumer group ID')
class ConsumerGroupOffsets(Resource):
    @consumer_groups_ns.doc('commit_offsets')
    @consumer_groups_ns.expect(offset_commit_model)
    def post(self, group_id):
        """Commit offsets for a consumer group."""
        try:
            data = request.get_json()
            offsets = data.get('offsets', {})
            broker.commit_offsets(group_id, offsets)
            return {'status': 'committed', 'group_id': group_id}
        except Exception as e:
            return {'error': str(e)}, 500

    @consumer_groups_ns.doc('fetch_offsets')
    @consumer_groups_ns.param('topics', 'Comma-separated list of topics', type='string')
    def get(self, group_id):
        """Fetch committed offsets for a consumer group."""
        try:
            topics_param = request.args.get('topics')
            if topics_param:
                topics = [t.strip() for t in topics_param.split(',')]
                offsets = broker.fetch_offsets_for_topics(group_id, topics)
            else:
                offsets = broker.fetch_all_offsets(group_id)
            return {'group_id': group_id, 'offsets': offsets}
        except Exception as e:
            return {'error': str(e)}, 500

    @consumer_groups_ns.doc('delete_offsets')
    def delete(self, group_id):
        """Delete all offsets for a consumer group."""
        try:
            broker.delete_group_offsets(group_id)
            return {'status': 'deleted', 'group_id': group_id}
        except Exception as e:
            return {'error': str(e)}, 500


@consumer_groups_ns.route('')
class ConsumerGroupList(Resource):
    @consumer_groups_ns.doc('list_consumer_groups')
    def get(self):
        """List all consumer groups with stored offsets."""
        try:
            groups = broker.list_consumer_groups()
            return {'groups': groups}
        except Exception as e:
            return {'error': str(e)}, 500


# Internal replication endpoints
@internal_ns.route('/replicate/<string:topic>/<int:partition>')
@internal_ns.param('topic', 'Topic name')
@internal_ns.param('partition', 'Partition number')
@internal_ns.param('from_offset', 'Starting offset for replication', type='integer')
class ReplicaFetch(Resource):
    @internal_ns.doc('replica_fetch')
    def get(self, topic, partition):
        """Fetch data for replication (internal use)."""
        try:
            from_offset = int(request.args.get('from_offset', 0))
            result = broker.handle_replica_fetch(topic, partition, from_offset)
            return jsonify(result)
        except Exception as e:
            return {'error': str(e)}, 500

@internal_ns.route('/isr/<string:topic>/<int:partition>')
@internal_ns.param('topic', 'Topic name')
@internal_ns.param('partition', 'Partition number')
class ISRUpdate(Resource):
    @internal_ns.doc('update_isr')
    def post(self, topic, partition):
        """Update ISR for a partition (internal use)."""
        try:
            data = request.get_json()
            broker.update_isr(
                topic, partition,
                data['broker_id'],
                data['replicated_offset']
            )
            return {'status': 'updated'}
        except Exception as e:
            return {'error': str(e)}, 500

@internal_ns.route('/create-topic')
class InternalTopicCreate(Resource):
    @internal_ns.doc('internal_create_topic')
    def post(self):
        """Create topic replicas on this broker (internal use)."""
        try:
            data = request.get_json()
            # Create the topic with assignments from the leader broker
            metadata = broker.create_topic_replicas(
                name=data['name'],
                num_partitions=data['num_partitions'],
                replication_factor=data['replication_factor'],
                partition_assignments=data['partition_assignments']
            )
            return jsonify(metadata)
        except Exception as e:
            return {'error': str(e)}, 500

@internal_ns.route('/elect-leader')
class LeaderElection(Resource):
    @internal_ns.doc('elect_leader')
    def post(self):
        """Elect a new leader for a partition (internal use)."""
        try:
            data = request.get_json()
            topic_name = data['topic']
            partition_id = data['partition']
            new_leader = data['new_leader']

            # Update the partition to become the new leader
            broker.handle_leader_election(topic_name, partition_id, new_leader)
            return {'status': 'leader elected', 'new_leader': new_leader}
        except Exception as e:
            return {'error': str(e)}, 500

@internal_ns.route('/check-health')
class HealthCheck(Resource):
    @internal_ns.doc('check_broker_health')
    def get(self):
        """Internal health check for leader election."""
        return {
            'broker_id': broker.broker_id,
            'status': 'healthy',
            'topics': broker.get_topics()
        }

# Health check endpoint
@app.route('/health')
def health_check():
    """Health check endpoint."""
    return {'status': 'healthy', 'broker_id': broker.broker_id if broker else None}


# ============================================
# Frontend Routes
# ============================================

@app.route('/')
def index():
    """Redirect to dashboard."""
    return redirect(url_for('dashboard'))


@app.route('/dashboard')
def dashboard():
    """Render dashboard page."""
    return render_template('dashboard.html')


@app.route('/playground')
def playground():
    """Render playground page."""
    return render_template('playground.html')


# ============================================
# Cluster Status API (for frontend)
# ============================================

@app.route('/api/v1/cluster/status')
def cluster_status():
    """Get aggregated cluster status for frontend."""
    import requests
    from config.cluster_config import CLUSTER_CONFIG

    brokers_status = []
    all_topics = {}

    # Check each broker
    for broker_id in CLUSTER_CONFIG.brokers:
        broker_url = f"http://localhost:{5001 + broker_id}"
        broker_info = {
            'broker_id': broker_id,
            'url': broker_url,
            'status': 'offline',
            'topics': []
        }

        try:
            response = requests.get(f"{broker_url}/internal/check-health", timeout=2)
            if response.status_code == 200:
                data = response.json()
                broker_info['status'] = 'online'
                broker_info['topics'] = data.get('topics', [])

                # Aggregate topic info
                for topic_data in data.get('topics', []):
                    topic_name = topic_data.get('name')
                    if topic_name and topic_name not in all_topics:
                        all_topics[topic_name] = topic_data
        except Exception:
            pass

        brokers_status.append(broker_info)

    return jsonify({
        'brokers': brokers_status,
        'topics': list(all_topics.values()),
        'timestamp': time.time()
    })


# SSE endpoint for real-time updates
sse_clients = []

@app.route('/api/v1/stream/cluster')
def stream_cluster():
    """SSE endpoint for real-time cluster updates."""
    def generate():
        client_queue = queue.Queue()
        sse_clients.append(client_queue)

        try:
            # Send initial status
            yield f"data: {json.dumps({'type': 'connected', 'broker_id': broker.broker_id if broker else None})}\n\n"

            while True:
                try:
                    # Wait for new data or timeout
                    message = client_queue.get(timeout=5)
                    yield f"data: {json.dumps(message)}\n\n"
                except queue.Empty:
                    # Send heartbeat
                    yield f"data: {json.dumps({'type': 'heartbeat', 'timestamp': time.time()})}\n\n"
        except GeneratorExit:
            pass
        finally:
            if client_queue in sse_clients:
                sse_clients.remove(client_queue)

    return Response(
        generate(),
        mimetype='text/event-stream',
        headers={
            'Cache-Control': 'no-cache',
            'Connection': 'keep-alive',
            'X-Accel-Buffering': 'no'
        }
    )


def broadcast_sse(message):
    """Broadcast message to all SSE clients."""
    for client_queue in sse_clients[:]:  # Copy to avoid modification during iteration
        try:
            client_queue.put_nowait(message)
        except queue.Full:
            pass


# Error handlers
@app.errorhandler(404)
def not_found(error):
    """Handle 404 errors."""
    return {'error': 'Resource not found'}, 404

@app.errorhandler(500)
def internal_error(error):
    """Handle 500 errors."""
    return {'error': 'Internal server error'}, 500