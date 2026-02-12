import argparse
import json
import logging
import csv
import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions
from apache_beam.options.pipeline_options import SetupOptions

# RE-USE CODE PROVIDED IN MILESTONE 2 AND 3
def build_dict(elements):
    label_map = {}
    for row in elements:
        try:
            # Only process if the row has at least 2 columns
            if len(row) >= 2:
                # Use .strip() to clean up whitespace/newlines
                key = str(row[1]).strip()
                # Mapping the profileName to itself as a label
                label_map[key] = key
        except (IndexError, TypeError):
            continue
    return label_map

class FilterAndConvertDoFn(beam.DoFn):
    def process(self, element, labels_dict):
        data = element
        
        # Get values and check if they are None or empty strings
        temp = data.get('temperature')
        press = data.get('pressure')
        p_name = str(data.get('profile_name'))

        if temp is None or press is None or temp == "" or press == "":
            return

        data['label'] = labels_dict.get(p_name, "Unknown-Station")

        try:
            data['pressure_psi'] = float(press) / 6.895
            data['temperature_f'] = (float(temp) * 1.8) + 32
            yield data
        except (TypeError, ValueError):
            return

def run(argv=None):
    parser = argparse.ArgumentParser()
    # These are our custom arguments
    parser.add_argument('--input', dest='input', required=True)
    parser.add_argument('--output', dest='output', required=True)
    parser.add_argument('--labels', dest='labels', required=True)
    
    known_args, pipeline_args = parser.parse_known_args(argv)
    
    # We pass the pipeline_args (runner, project, etc.) to PipelineOptions
    pipeline_options = PipelineOptions(pipeline_args)
    # Set this to True inside the code instead of the command line to avoid errors
    pipeline_options.view_as(SetupOptions).save_main_session = True
    
    with beam.Pipeline(options=pipeline_options) as p:
        labels = (p 
            | 'Read Labels' >> beam.io.ReadFromText(
                known_args.labels, 
                skip_header_lines=1, 
                validate=False
            )
            | 'Parse CSV' >> beam.Map(lambda line: next(csv.reader([line])))
            | 'To Dict' >> beam.CombineGlobally(build_dict)
        )

        messages = (p 
            | "Read from Pub/Sub" >> beam.io.ReadFromPubSub(topic=known_args.input)
            | "toDict" >> beam.Map(lambda x: json.loads(x.decode('utf-8')))
        )
        
        processed = messages | 'ProcessData' >> beam.ParDo(FilterAndConvertDoFn(), beam.pvalue.AsSingleton(labels))
        
        (processed 
            | 'to byte' >> beam.Map(lambda x: json.dumps(x).encode('utf8'))
            | 'to Pub/sub' >> beam.io.WriteToPubSub(topic=known_args.output)
        )

if __name__ == '__main__':
    logging.getLogger().setLevel(logging.INFO)
    run()