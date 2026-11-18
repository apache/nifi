/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

import * as d3 from 'd3';
import {
    appendDrainingBadge,
    DRAINING_BADGE_HORIZONTAL_PADDING,
    DRAINING_BADGE_ICON_GAP,
    updateDrainingBadge
} from './draining-badge.utils';
import { CanvasConstants } from '../canvas.constants';

describe('draining badge utils', () => {
    const LABEL_WIDTH = 40;
    const ICON_WIDTH = 8;

    function setup() {
        const svg = document.createElementNS('http://www.w3.org/2000/svg', 'svg');
        document.body.appendChild(svg);
        const details = d3.select(svg).append('g').attr('class', 'process-group-details');

        return {
            details,
            cleanup: () => svg.remove()
        };
    }

    function measureText<P extends d3.BaseType, PD>(badge: d3.Selection<SVGGElement, unknown, P, PD>): void {
        const label = badge.select<SVGTextElement>('text.process-group-draining-badge-label').node() as SVGTextElement;
        const icon = badge.select<SVGTextElement>('text.process-group-draining-badge-icon').node() as SVGTextElement;
        label.getComputedTextLength = () => LABEL_WIDTH;
        icon.getComputedTextLength = () => ICON_WIDTH;
    }

    it('appends a hidden badge with an info icon, vertically centered in the queued row', () => {
        const { details, cleanup } = setup();
        const queuedRowY = 66;

        appendDrainingBadge(details, queuedRowY);

        const badge = details.select('g.process-group-draining-badge');
        const background = badge.select('rect.process-group-draining-badge-background');
        const top = Number(background.attr('y'));
        const bottom = top + Number(background.attr('height'));
        const rowCenter = queuedRowY + CanvasConstants.PROCESS_GROUP_STATS_ROW_HEIGHT / 2;

        expect(badge.style('visibility')).toBe('hidden');
        expect(badge.select('text.process-group-draining-badge-label').text()).toBe('Draining');
        expect(badge.select('text.process-group-draining-badge-icon').text()).toBe('\uf05a');
        expect(Number(background.attr('height'))).toBe(CanvasConstants.PROCESS_GROUP_DRAINING_BADGE_HEIGHT);
        expect(Number(background.attr('rx'))).toBe(2);
        expect(Number(background.attr('ry'))).toBe(2);
        expect(top).toBeGreaterThan(queuedRowY);
        expect(bottom).toBeLessThan(queuedRowY + CanvasConstants.PROCESS_GROUP_STATS_ROW_HEIGHT);
        expect((top + bottom) / 2).toBe(rowCenter);
        expect(Number(badge.select('text.process-group-draining-badge-label').attr('y'))).toBe(rowCenter);
        expect(Number(badge.select('text.process-group-draining-badge-icon').attr('y'))).toBe(rowCenter);

        cleanup();
    });

    it('lays out padding, label, gap, and icon so the content ends at the requested edge', () => {
        const { details, cleanup } = setup();
        const contentRightEdgeX = 370;

        measureText(appendDrainingBadge(details, 66));
        const badge = updateDrainingBadge(details, true, () => contentRightEdgeX);

        const label = badge.select('text.process-group-draining-badge-label');
        const icon = badge.select('text.process-group-draining-badge-icon');
        const background = badge.select('rect.process-group-draining-badge-background');
        const backgroundX = Number(background.attr('x'));
        const backgroundWidth = Number(background.attr('width'));
        const labelX = Number(label.attr('x'));
        const iconX = Number(icon.attr('x'));

        expect(label.attr('text-anchor')).toBe('start');
        expect(icon.attr('text-anchor')).toBe('start');
        expect(labelX).toBe(backgroundX + DRAINING_BADGE_HORIZONTAL_PADDING);
        expect(iconX).toBe(labelX + LABEL_WIDTH + DRAINING_BADGE_ICON_GAP);
        expect(iconX + ICON_WIDTH).toBe(contentRightEdgeX);
        expect(backgroundX + backgroundWidth).toBe(contentRightEdgeX + DRAINING_BADGE_HORIZONTAL_PADDING);

        cleanup();
    });

    it('toggles badge visibility', () => {
        const { details, cleanup } = setup();
        appendDrainingBadge(details, 66);

        expect(updateDrainingBadge(details, true, () => 370).style('visibility')).toBe('visible');
        expect(updateDrainingBadge(details, false, () => 370).style('visibility')).toBe('hidden');

        cleanup();
    });

    it('does not measure the content edge when the badge is hidden', () => {
        const { details, cleanup } = setup();
        appendDrainingBadge(details, 66);
        const getContentRightEdgeX = vi.fn(() => 370);

        updateDrainingBadge(details, false, getContentRightEdgeX);

        expect(getContentRightEdgeX).not.toHaveBeenCalled();

        cleanup();
    });
});
