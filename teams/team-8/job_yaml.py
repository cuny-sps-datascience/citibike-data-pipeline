resources:
  jobs:
    team_8_score_location:
      name: team-8-score-location
      tasks:
        - task_key: score_location
          notebook_task:
            notebook_path: /Workspace/Users/wforero1@gmail.com/citibike-data-pipeline-v2/teams/team-8/30_score_location
            source: WORKSPACE
        - task_key: score_rebalancing
          depends_on:
            - task_key: score_location
          notebook_task:
            notebook_path: /Workspace/Users/wforero1@gmail.com/citibike-data-pipeline-v2/teams/team-8/31_score_rebalancing
            base_parameters:
              request_id: "{{tasks.score_location.values.request_id}}"
            source: WORKSPACE
        - task_key: score_ride_demand
          depends_on:
            - task_key: score_location
          notebook_task:
            notebook_path: /Workspace/Users/wforero1@gmail.com/citibike-data-pipeline-v2/teams/team-8/33_score_ride_demand
            base_parameters:
              request_id: "{{tasks.score_location.values.request_id}}"
            source: WORKSPACE
      queue:
        enabled: true
      parameters:
        - name: lat
          default: "40.7527"
        - name: lon
          default: "-73.9772"
        - name: site_name
          default: Grand Central Test
        - name: run_mode
          default: production
      performance_target: PERFORMANCE_OPTIMIZED
      parent_path: /Workspace/Users/wforero1@gmail.com
