"""Flask API for Consumer Group Coordinator."""

from flask import Flask, jsonify, request
from flask_restx import Api, Resource, fields, Namespace
from flask_cors import CORS
from src.consumer_group.coordinator import ConsumerGroupCoordinator

# Create Flask app
app = Flask(__name__)
CORS(app)

# Initialize Flask-RESTX
api = Api(
    app,
    version='1.0',
    title='Consumer Group Coordinator API',
    description='API for managing Kafka consumer groups',
    doc='/swagger'
)

# Create namespace
groups_ns = api.namespace('api/v1/groups', description='Consumer group operations')

# Define models for Swagger
join_request_model = api.model('JoinGroupRequest', {
    'consumer_id': fields.String(description='Consumer ID', required=True),
    'topics': fields.List(fields.String, description='Topics to subscribe to', required=True)
})

sync_request_model = api.model('SyncGroupRequest', {
    'member_id': fields.String(description='Member ID', required=True),
    'generation_id': fields.Integer(description='Generation ID', required=True),
    'assignment': fields.Raw(description='Assignment (from leader)', required=False)
})

heartbeat_request_model = api.model('HeartbeatRequest', {
    'member_id': fields.String(description='Member ID', required=True),
    'generation_id': fields.Integer(description='Generation ID', required=True)
})

leave_request_model = api.model('LeaveGroupRequest', {
    'member_id': fields.String(description='Member ID', required=True)
})

# Global coordinator instance
coordinator = None


def create_app(coordinator_instance: ConsumerGroupCoordinator):
    """Create Flask app with coordinator instance.

    Args:
        coordinator_instance: ConsumerGroupCoordinator instance

    Returns:
        Flask app
    """
    global coordinator
    coordinator = coordinator_instance
    return app


# Group list endpoint
@groups_ns.route('')
class GroupList(Resource):
    @groups_ns.doc('list_groups')
    def get(self):
        """List all consumer groups."""
        try:
            groups = coordinator.list_groups()
            return jsonify(groups)
        except Exception as e:
            return {'error': str(e)}, 500


# Group detail endpoint
@groups_ns.route('/<string:group_id>')
@groups_ns.param('group_id', 'Consumer group ID')
class GroupDetail(Resource):
    @groups_ns.doc('get_group')
    def get(self, group_id):
        """Get consumer group details."""
        try:
            group = coordinator.get_group(group_id)
            if group:
                return jsonify(group)
            return {'error': 'Group not found'}, 404
        except Exception as e:
            return {'error': str(e)}, 500

    @groups_ns.doc('delete_group')
    def delete(self, group_id):
        """Delete a consumer group (force removes all members)."""
        try:
            result = coordinator.delete_group(group_id)
            if result.get('status') == 'not_found':
                return result, 404
            return result
        except Exception as e:
            return {'error': str(e)}, 500


# Join group endpoint
@groups_ns.route('/<string:group_id>/join')
@groups_ns.param('group_id', 'Consumer group ID')
class JoinGroup(Resource):
    @groups_ns.doc('join_group')
    @groups_ns.expect(join_request_model)
    def post(self, group_id):
        """Join a consumer group."""
        try:
            data = request.get_json()
            consumer_id = data.get('consumer_id')
            topics = data.get('topics', [])

            if not consumer_id:
                return {'error': 'consumer_id is required'}, 400
            if not topics:
                return {'error': 'topics is required'}, 400

            response = coordinator.handle_join_group(group_id, consumer_id, topics)
            return jsonify(response.model_dump())
        except Exception as e:
            return {'error': str(e)}, 500


# Sync group endpoint
@groups_ns.route('/<string:group_id>/sync')
@groups_ns.param('group_id', 'Consumer group ID')
class SyncGroup(Resource):
    @groups_ns.doc('sync_group')
    @groups_ns.expect(sync_request_model)
    def post(self, group_id):
        """Sync with a consumer group to get partition assignment."""
        try:
            data = request.get_json()
            member_id = data.get('member_id')
            generation_id = data.get('generation_id')
            assignment = data.get('assignment')

            if not member_id:
                return {'error': 'member_id is required'}, 400
            if generation_id is None:
                return {'error': 'generation_id is required'}, 400

            response = coordinator.handle_sync_group(
                group_id, member_id, generation_id, assignment
            )
            return jsonify(response.model_dump())
        except Exception as e:
            return {'error': str(e)}, 500


# Heartbeat endpoint
@groups_ns.route('/<string:group_id>/heartbeat')
@groups_ns.param('group_id', 'Consumer group ID')
class Heartbeat(Resource):
    @groups_ns.doc('heartbeat')
    @groups_ns.expect(heartbeat_request_model)
    def post(self, group_id):
        """Send heartbeat to consumer group."""
        try:
            data = request.get_json()
            member_id = data.get('member_id')
            generation_id = data.get('generation_id')

            if not member_id:
                return {'error': 'member_id is required'}, 400
            if generation_id is None:
                return {'error': 'generation_id is required'}, 400

            response = coordinator.handle_heartbeat(group_id, member_id, generation_id)
            return jsonify(response.model_dump())
        except Exception as e:
            return {'error': str(e)}, 500


# Leave group endpoint
@groups_ns.route('/<string:group_id>/leave')
@groups_ns.param('group_id', 'Consumer group ID')
class LeaveGroup(Resource):
    @groups_ns.doc('leave_group')
    @groups_ns.expect(leave_request_model)
    def post(self, group_id):
        """Leave a consumer group."""
        try:
            data = request.get_json()
            member_id = data.get('member_id')

            if not member_id:
                return {'error': 'member_id is required'}, 400

            response = coordinator.handle_leave_group(group_id, member_id)
            return jsonify(response)
        except Exception as e:
            return {'error': str(e)}, 500


# Health check endpoint
@app.route('/health')
def health_check():
    """Health check endpoint."""
    return {
        'status': 'healthy',
        'service': 'consumer-group-coordinator'
    }


# Error handlers
@app.errorhandler(404)
def not_found(error):
    """Handle 404 errors."""
    return {'error': 'Resource not found'}, 404


@app.errorhandler(500)
def internal_error(error):
    """Handle 500 errors."""
    return {'error': 'Internal server error'}, 500
